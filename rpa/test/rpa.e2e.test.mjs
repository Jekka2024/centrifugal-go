import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { Centrifuge } from 'centrifuge';
import { createRpaClient } from '../client/rpa-client.mjs';

const exec = promisify(execFile);
const shop = { third_type: 3, third_shop_id: '900719925474099312345' };
const snapshot = {
  total_memory_mb: 8192, used_memory_mb: 2048, available_memory_mb: 6144,
  shops: [{ third_type: 3, third_shop_ids: [shop.third_shop_id] }],
};
const envelope = (delivery) => ({ status: 'success', code: 1000, data: { delivery } });

async function until(check, description, timeout = 6000) {
  const deadline = Date.now() + timeout;
  while (Date.now() < deadline) {
    const result = check();
    if (result) return result;
    await delay(25);
  }
  assert.fail('Timed out waiting for ' + description);
}

function deferred() {
  let resolve;
  const promise = new Promise((done) => { resolve = done; });
  return { promise, resolve };
}

async function availablePort() {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  return String(port);
}

function createFixture() {
  const events = [];
  let save = () => true;
  const server = createServer(async (request, response) => {
    let body = '';
    for await (const chunk of request) body += chunk;
    const event = JSON.parse(body);
    assert.equal(request.url, '/api/v1/internal/rpa-client/event');
    assert.equal(request.method, 'POST');
    const authorized = request.headers['jekka-access-token'] === 'local-' + event.jk_user_id;
    events.push(event);
    const saved = authorized && await save(event);
    response.writeHead(200, { 'Content-Type': 'application/json' });
    response.end(JSON.stringify({ code: authorized ? 10000 : 10101, data: { saved } }));
  });
  return { server, events, intercept: (handler) => { save = handler ?? (() => true); } };
}

test('Centrifugo replaces the Node RPA transport over HTTP and real WebSockets', { timeout: 100_000 }, async (t) => {
  const fixture = createFixture();
  fixture.server.listen(0, '127.0.0.1');
  await once(fixture.server, 'listening');
  const key = randomBytes(32).toString('hex');
  const project = 'centrifugal-rpa-test-' + process.pid;
  const env = {
    ...process.env,
    APP_HOST_PUCK: 'http://host.docker.internal:' + fixture.server.address().port,
    CENTRIFUGO_API_KEY: key,
    RPA_PORT: '0',
    CENTRIFUGO_PORT: await availablePort(),
  };
  const compose = (...args) => exec('docker', ['compose', '-p', project, ...args], { env, timeout: 40_000 });
  const clients = [];
  t.after(async () => {
    for (const client of clients) client.disconnect();
    try {
      if (t.signal.aborted) console.error((await compose('logs', '--tail', '60')).stdout);
    } finally {
      try {
        await compose('down');
      } finally {
        await new Promise((resolve) => fixture.server.close(resolve));
      }
    }
  });
  await compose('up', '-d', '--wait', '--wait-timeout', '20');
  const [apiHost, wsHost] = await Promise.all([
    compose('port', 'rpa', '9703').then(({ stdout }) => stdout.trim()),
    compose('port', 'centrifugo', '8000').then(({ stdout }) => stdout.trim()),
  ]);
  const endpoint = 'ws://' + wsHost + '/connection/websocket';
  const post = (path, command, host = apiHost, headers = {}) => fetch('http://' + host + path, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...headers },
    body: JSON.stringify(command),
    signal: AbortSignal.timeout(7000),
  });
  const push = async (command) => {
    const response = await post('/rpa/push/task', command);
    assert.equal(response.status, 200);
    return response.json();
  };

  function robot(user, device, token = 'local-' + user) {
    const ready = [];
    const messages = [];
    const disconnects = [];
    const client = createRpaClient(endpoint, {
      getAuth: async () => ({ jk_user_id: user, device_id: device, access_token: token }),
      onReady: (identity) => ready.push(identity),
      onTask: (command) => messages.push(command),
      onDisconnect: (event) => disconnects.push(event),
    });
    clients.push(client);
    client.connect();
    return { client, ready, messages, disconnects };
  }

  const high = robot(801, 'high');
  const low = robot(801, 'low');
  const other = robot(802, 'other');
  const highRoute = await until(() => high.ready[0], 'high ready');
  const lowRoute = await until(() => low.ready[0], 'low ready');
  await until(() => other.ready[0], 'other ready');
  const taskData = { task_id: '41', rpa_task_log_id: '90071992547409939999', log_id: 'e2e-trace', resource_id: '41:07' };
  const run = { event_type: 'run_rpa_task', data: { ...taskData, ...highRoute }, target_shop: shop };

  await t.test('authenticates with Puck and hides proxy, API and other devices’ task channels', async () => {
    const bad = robot(801, 'bad-token', 'local-802');
    assert.equal((await until(() => bad.disconnects[0], 'denied handshake')).reason, 'PERSISTENCE_UNAVAILABLE');
    assert.equal(bad.ready.length, 0);
    assert.equal(highRoute.jk_user_id, 801);
    assert.notEqual(highRoute.socket_id, lowRoute.socket_id);
    assert.notEqual(highRoute.conn_id, lowRoute.conn_id);
    assert.equal(Object.hasOwn(highRoute, 'access_token'), false);
    const { stdout, stderr } = await compose('logs', '--no-color', 'centrifugo', 'rpa');
    assert.doesNotMatch(stdout + stderr, /local-80[12]/);
    const spy = new Centrifuge(endpoint, { data: { access_token: 'local-802', jk_user_id: 802, device_id: 'spy' } });
    clients.push(spy);
    const forbidden = spy.newSubscription('rpa-task:' + highRoute.socket_id);
    const denied = once(forbidden, 'unsubscribed');
    spy.connect();
    forbidden.subscribe();
    assert.equal((await denied)[0].reason, 'permission denied');
    spy.disconnect();
    assert.equal((await post('/api/publish', {}, wsHost, { 'X-API-Key': key })).status, 404);
    assert.equal((await post('/connect', {})).status, 404);
    assert.equal((await post('/chat-bot/push/message', { gateway: 'client' })).status, 404);
  });

  await t.test('requires a saved heartbeat and matches account, device, connection and exact shop', async () => {
    assert.deepEqual(await push(run), envelope('absent'));
    assert.deepEqual(await high.client.status({}), { saved: false, error_code: 'INVALID_PAYLOAD' });
    fixture.intercept((event) => event.device_id !== 'high' || event.kind !== 'status');
    assert.deepEqual(await high.client.status(snapshot), { saved: false, error_code: 'PERSISTENCE_UNAVAILABLE' });
    assert.deepEqual(await push(run), envelope('absent'));
    fixture.intercept();
    assert.deepEqual(await high.client.status({ ...snapshot, log_id: 'heartbeat-trace' }), { saved: true });
    assert.deepEqual(await low.client.status({ ...snapshot, used_memory_mb: 0, available_memory_mb: 0, shops: [] }), { saved: true });
    assert.deepEqual(await other.client.status(snapshot), { saved: true });
    const latest = fixture.events.find((event) => event.log_id === 'heartbeat-trace');
    assert.equal(latest.total_memory_mb, 8192);
    assert.equal(latest.available_memory_mb, 6144);
    assert.equal(latest.browser_type, 'chrome');
    assert.equal(latest.socket_id, highRoute.socket_id);
    for (const mismatch of [
      { ...run, data: { ...run.data, jk_user_id: 802 } },
      { ...run, data: { ...run.data, conn_id: lowRoute.conn_id } },
      { ...run, data: { ...run.data, device_id: lowRoute.device_id } },
      { ...run, target_shop: { ...shop, third_type: '3' } },
      { ...run, target_shop: { ...shop, third_shop_id: shop.third_shop_id + '0' } },
      { ...run, target_shop: null },
    ]) assert.deepEqual(await push(mismatch), envelope('absent'));
    assert.deepEqual(await push(run), envelope('emitted'));
    assert.deepEqual(await until(() => high.messages[0], 'RUN'), { event_type: run.event_type, data: run.data });
    await delay(100);
    assert.equal(low.messages.length + other.messages.length, 0);
  });

  await t.test('sends CONTINUE and STOP to the same device and supports the RPA branch of the shared HTTP route', async () => {
    const data = { ...run.data, inputs: { pin: '0001' } };
    const command = { event_type: 'continue_rpa_task', data };
    const response = await post('/chat-bot/push/message', { gateway: 'rpa', room: 'rpa_801', event: 'rpa.task', data: command });
    assert.deepEqual(await response.json(), envelope('emitted'));
    assert.deepEqual(await until(() => high.messages[1], 'CONTINUE'), command);
    const stop = { event_type: 'stop_rpa_task', data: run.data };
    assert.deepEqual(await push(stop), envelope('emitted'));
    assert.deepEqual(await until(() => high.messages[2], 'STOP'), stop);
  });

  await t.test('keeps the newest saved heartbeat when Puck confirms out of order', async () => {
    const old = deferred();
    fixture.intercept((event) => event.log_id === 'old-heartbeat' ? old.promise : true);
    const earlier = high.client.status({ ...snapshot, log_id: 'old-heartbeat', shops: [] }).catch((error) => error);
    try {
      const first = await until(() => fixture.events.find((event) => event.log_id === 'old-heartbeat'), 'slow heartbeat at Puck');
      assert.deepEqual(await high.client.status({ ...snapshot, log_id: 'new-heartbeat' }), { saved: true });
      assert.equal(fixture.events.find((event) => event.log_id === 'new-heartbeat').seq, first.seq + 1);
    } finally {
      old.resolve(true);
      fixture.intercept();
    }
    assert.deepEqual(await earlier, { saved: true });
    assert.deepEqual(await push(run), envelope('emitted'));
    await until(() => high.messages.length === 4, 'task after reordered heartbeat');
  });

  await t.test('routes to exactly one eligible session when Puck omits a specific device', async () => {
    await low.client.status(snapshot);
    const counts = [high.messages.length, low.messages.length, other.messages.length];
    const command = { event_type: run.event_type, data: { ...taskData, jk_user_id: '00801' }, target_shop: shop };
    assert.deepEqual(await push(command), envelope('emitted'));
    await until(() => high.messages.length + low.messages.length > counts[0] + counts[1], 'single eligible device');
    await delay(100);
    assert.equal(high.messages.length + low.messages.length, counts[0] + counts[1] + 1);
    assert.equal(other.messages.length, counts[2]);
  });

  await t.test('stops dispatch during logout, restores it on failure and keeps successful logout terminal', async () => {
    const pending = deferred();
    fixture.intercept((event) => event.log_id === 'failed-logout' ? pending.promise : true);
    const loggingOut = high.client.logout({ log_id: 'failed-logout' }).catch((error) => error);
    try {
      await until(() => fixture.events.some((event) => event.log_id === 'failed-logout'), 'blocked logout at Puck');
      assert.deepEqual(await push(run), envelope('absent'));
    } finally {
      pending.resolve(false);
      fixture.intercept();
    }
    assert.deepEqual(await loggingOut, { saved: false, error_code: 'PERSISTENCE_UNAVAILABLE' });
    assert.deepEqual(await push(run), envelope('emitted'));
    assert.deepEqual(await high.client.logout(), { saved: true });
    await until(() => high.disconnects[0], 'client logout');
    assert.deepEqual(await push(run), envelope('absent'));

    const passive = new Centrifuge(endpoint, { data: { access_token: 'local-801', jk_user_id: 801, device_id: 'passive-logout' } });
    clients.push(passive);
    const connected = once(passive, 'connected');
    passive.connect();
    await connected;
    const disconnected = once(passive, 'disconnected');
    assert.deepEqual((await passive.rpc('rpa.logout', {})).data, { saved: true });
    assert.equal((await disconnected)[0].reason, 'LOGGED_OUT');
    assert.equal(fixture.events.some((event) => event.kind === 'offline' && event.socket_id === highRoute.socket_id), false);
  });

  let freshAt;
  await t.test('cleans up disconnects and binds reconnects to new routing identifiers', async () => {
    low.client.disconnect();
    const offline = () => fixture.events.some((event) => event.kind === 'offline' && event.socket_id === lowRoute.socket_id);
    await until(offline, 'offline at Puck');
    low.client.connect();
    const newRoute = await until(() => low.ready[1], 'reconnect');
    assert.notEqual(newRoute.socket_id, lowRoute.socket_id);
    assert.notEqual(newRoute.conn_id, lowRoute.conn_id);
    const oldStop = { event_type: 'stop_rpa_task', data: { ...taskData, ...lowRoute } };
    assert.deepEqual(await push(oldStop), envelope('absent'));
    freshAt = Date.now();
    assert.deepEqual(await low.client.status(snapshot), { saved: true });
    await other.client.status(snapshot);

    const largeData = { ...taskData, ...newRoute, payload: '' };
    const largeTask = { event_type: 'run_rpa_task', data: largeData };
    const emptySize = Buffer.byteLength(JSON.stringify(largeTask));
    largeData.payload = 'z'.repeat(50 * 1024 * 1024 - emptySize);
    const last = low.messages.length;
    assert.deepEqual(await push(largeTask), envelope('emitted'));
    assert.equal((await until(() => low.messages[last], 'large task frame')).data.payload.length, largeData.payload.length);
    low.messages[last] = { event_type: largeTask.event_type };
  });

  await t.test('returns an HTTP failure when Centrifugo is unavailable so Puck keeps delivery unknown', async () => {
    const command = { ...run, data: { ...taskData, ...low.ready[1] } };
    await compose('pause', 'centrifugo');
    try {
      const response = await post('/rpa/push/task', command);
      assert.equal(response.status, 500);
      assert.equal((await response.json()).data?.delivery, undefined);
    } finally {
      await compose('unpause', 'centrifugo');
    }
    assert.deepEqual(await push(command), envelope('emitted'));
  });

  await t.test('expires RUN and CONTINUE after 30 seconds while preserving STOP for that connection', async () => {
    const data = { ...taskData, ...low.ready[1] };
    await delay(Math.max(0, freshAt + 30_500 - Date.now()));
    assert.deepEqual(await push({ event_type: 'run_rpa_task', data }), envelope('absent'));
    assert.deepEqual(await push({ event_type: 'continue_rpa_task', data }), envelope('absent'));
    const last = low.messages.length;
    assert.deepEqual(await push({ event_type: 'stop_rpa_task', data }), envelope('emitted'));
    assert.equal((await until(() => low.messages[last], 'STOP with expired heartbeat')).event_type, 'stop_rpa_task');
  });

  await t.test('automatically reconnects after Centrifugo restarts and keeps old task routes closed', async () => {
    const oldRoute = low.ready[1];
    const oldCount = low.messages.length;
    await compose('kill', '-s', 'SIGKILL', 'centrifugo');
    await compose('up', '-d', '--wait', '--wait-timeout', '20', 'centrifugo');
    assert.equal((await compose('port', 'centrifugo', '8000')).stdout.trim(), wsHost);
    const newRoute = await until(() => low.ready[2], 'automatic reconnect', 12_000);
    assert.ok(low.disconnects.some((event) => event.reconnecting));
    assert.notEqual(newRoute.socket_id, oldRoute.socket_id);
    assert.notEqual(newRoute.conn_id, oldRoute.conn_id);
    const oldStop = { event_type: 'stop_rpa_task', data: { ...taskData, ...oldRoute } };
    assert.deepEqual(await push(oldStop), envelope('absent'));
    const offline = () => fixture.events.some((event) => event.kind === 'offline' && event.socket_id === oldRoute.socket_id);
    await until(offline, 'offline after broker restart');
    const newRun = { ...run, data: { ...taskData, ...newRoute } };
    assert.deepEqual(await push(newRun), envelope('absent'));
    assert.equal(low.messages.length, oldCount);
    assert.deepEqual(await low.client.status(snapshot), { saved: true });
    assert.deepEqual(await push(newRun), envelope('emitted'));
    const received = await until(() => low.messages[oldCount], 'RUN after reconnect');
    assert.deepEqual(received, { event_type: newRun.event_type, data: newRun.data });
  });
});
