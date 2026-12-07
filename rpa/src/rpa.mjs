import { randomUUID } from 'node:crypto';
import { isRecord, logId, parseStatus, userId } from './protocol.mjs';

const STATUS_TTL_MS = 30_000;
const SESSION_TTL_SECONDS = 15;
const PRESENCE_JOIN_GRACE_MS = 5000;
const NOT_AUTHENTICATED = { saved: false, error_code: 'NOT_AUTHENTICATED' };
const PERSISTENCE_UNAVAILABLE = { saved: false, error_code: 'PERSISTENCE_UNAVAILABLE' };

const onlineChannel = (accountId) => 'rpa-online:' + accountId;
const taskChannel = (clientId) => 'rpa-task:' + clientId;
const expiresAt = () => Math.floor(Date.now() / 1000) + SESSION_TTL_SECONDS;

function canReceive(session, command, now) {
  const { event_type, data, target_shop } = command;
  const { socket_id, device_id, conn_id } = session.identity;
  if (session.phase !== 'ready') return false;
  if (data.socket_id && data.socket_id !== socket_id) return false;
  if (data.device_id && data.device_id !== device_id) return false;
  if (data.conn_id && data.conn_id !== conn_id) return false;
  const age = now - session.statusAt;
  if (event_type !== 'stop_rpa_task' && !(age >= 0 && age <= STATUS_TTL_MS)) return false;
  if (target_shop === undefined) return true;
  return isRecord(target_shop) && session.shops.some((shop) =>
    shop.third_type === target_shop.third_type && shop.third_shop_ids.includes(target_shop.third_shop_id),
  );
}

export class Rpa {
  #sessions = new Map();
  #accounts = new Map();
  #sweepInFlight;

  constructor(upstreams) {
    this.upstreams = upstreams;
  }

  // Puck 核验令牌和账号，并保存上线事件。通过后才交给 Centrifugo 建连。
  async connect({ client, data }) {
    const accountId = userId(data?.jk_user_id);
    const { device_id, access_token } = isRecord(data) ? data : {};
    if (!accountId || !client || typeof device_id !== 'string' || !device_id || typeof access_token !== 'string' || !access_token) {
      return { disconnect: { code: 4501, reason: 'INVALID_PAYLOAD' } };
    }
    const identity = {
      jk_user_id: data.jk_user_id,
      device_id,
      conn_id: randomUUID(),
      connection_started_at_ms: Date.now(),
      socket_id: client,
    };
    const session = {
      accountId, identity, accessToken: access_token, phase: 'ready',
      seq: 0, savedStatusSeq: 0, statusAt: Number.NaN, shops: [], publications: new Set(),
    };
    const { ack } = await this.#save(session, 'online');
    if (!ack.saved) return { disconnect: { code: 4502, reason: 'PERSISTENCE_UNAVAILABLE' } };
    session.confirmedAt = Date.now();
    this.#sessions.set(client, session);
    if (!this.#accounts.has(accountId)) this.#accounts.set(accountId, new Set());
    this.#accounts.get(accountId).add(session);
    const channels = [onlineChannel(accountId), taskChannel(client)];
    return { result: { user: accountId, data: identity, expire_at: expiresAt(), channels } };
  }

  refresh({ client, user }) {
    const session = this.#sessions.get(client);
    return { result: session && session.accountId === user ? { expire_at: expiresAt() } : { expired: true } };
  }

  async rpc({ client, user, method, data }) {
    const session = this.#sessions.get(client);
    if (session?.accountId !== user || session?.phase !== 'ready') return { result: { data: NOT_AUTHENTICATED } };
    session.seenOnline = true;
    if (method === 'rpa.status') return { result: { data: await this.#status(session, data) } };
    if (method === 'rpa.logout') return { result: { data: await this.#logout(session, data?.log_id) } };
    return { error: { code: 404, message: 'Unknown RPA method' } };
  }

  async push(accountId, command, trace) {
    const sessions = this.#accounts.get(accountId);
    const now = Date.now();
    if (!sessions || !Array.from(sessions).some((session) => canReceive(session, command, now))) return { delivery: 'absent' };
    const present = await this.#presence(accountId);
    const checkedAt = Date.now();
    const target = Array.from(sessions).find((session) => Object.hasOwn(present, session.identity.socket_id) &&
      canReceive(session, command, checkedAt));
    if (!target) return { delivery: 'absent' };

    const { event_type, data } = command;
    // 只发布到这一条连接的频道。发布结果未知时让 Puck 按原流程处理。
    const publication = this.upstreams.centrifugo('publish', {
      channel: taskChannel(target.identity.socket_id),
      data: { event_type, data: { ...data, log_id: trace } },
      skip_history: true,
    });
    target.publications.add(publication);
    try {
      await publication;
    } finally {
      target.publications.delete(publication);
    }
    console.info('RPA task emitted', event_type, trace, target.identity.socket_id);
    return { delivery: 'emitted' };
  }

  sweep() {
    this.#sweepInFlight ??= this.#checkConnections().finally(() => { this.#sweepInFlight = undefined; });
    return this.#sweepInFlight;
  }

  async close() {
    await this.#sweepInFlight;
    await Promise.all(Array.from(this.#sessions.values(), (session) => this.#offline(session)));
  }

  async #save(session, kind, payload = {}, trace = logId()) {
    const seq = ++session.seq;
    const saved = await this.upstreams.saveEvent({ ...payload, ...session.identity, kind, seq, log_id: trace }, session.accessToken);
    if (saved && kind !== 'status') console.info('RPA event saved', kind, trace, session.identity.socket_id);
    return { seq, ack: saved ? { saved: true } : PERSISTENCE_UNAVAILABLE };
  }

  async #status(session, body) {
    const receivedAt = Date.now();
    const status = parseStatus(body);
    if (!status) return { saved: false, error_code: 'INVALID_PAYLOAD' };
    const { ack, seq } = await this.#save(session, 'status', status, logId(body.log_id));
    // 只用最新已保存的快照，避免上游响应乱序覆盖店铺或延长状态有效期。
    if (ack.saved && session.phase !== 'closed' && seq > session.savedStatusSeq) {
      session.savedStatusSeq = seq;
      session.statusAt = receivedAt;
      session.shops = status.shops;
    }
    return ack;
  }

  async #logout(session, trace) {
    session.phase = 'loggingOut';
    await Promise.allSettled(session.publications);
    const { ack } = await this.#save(session, 'logout', {}, logId(trace));
    if (!ack.saved) {
      session.phase = 'ready';
      return ack;
    }
    this.#forget(session);
    // 让客户端先收到 RPC 确认，随后关闭仍未主动断开的连接。
    setTimeout(() => {
      this.upstreams.centrifugo('disconnect', {
        user: session.accountId,
        client: session.identity.socket_id,
        disconnect: { code: 4503, reason: 'LOGGED_OUT' },
      }).catch((error) => console.warn('RPA disconnect unavailable', error.message));
    }, 500).unref();
    return ack;
  }

  async #presence(accountId) {
    const { presence } = await this.upstreams.centrifugo('presence', { channel: onlineChannel(accountId) });
    if (presence !== undefined && !isRecord(presence)) throw new Error('Invalid Centrifugo presence response');
    return presence ?? {};
  }

  async #checkConnections() {
    await Promise.all(Array.from(this.#accounts, async ([accountId, sessions]) => {
      const checkedAt = Date.now();
      const candidates = Array.from(sessions, (session) => ({ session, wasOnline: session.seenOnline }))
        .filter(({ session }) => session.phase === 'ready');
      if (!candidates.length) return;
      try {
        const present = await this.#presence(accountId);
        await Promise.all(candidates.map(async ({ session, wasOnline }) => {
          if (session.phase !== 'ready') return;
          if (Object.hasOwn(present, session.identity.socket_id)) session.seenOnline = true;
          else if (wasOnline || checkedAt - session.confirmedAt >= PRESENCE_JOIN_GRACE_MS) await this.#offline(session);
        }));
      } catch (error) {
        console.warn('RPA presence unavailable', error.message);
      }
    }));
  }

  async #offline(session) {
    this.#forget(session);
    await this.#save(session, 'offline');
  }

  #forget(session) {
    session.phase = 'closed';
    this.#sessions.delete(session.identity.socket_id);
    const sessions = this.#accounts.get(session.accountId);
    sessions.delete(session);
    if (!sessions.size) this.#accounts.delete(session.accountId);
  }
}
