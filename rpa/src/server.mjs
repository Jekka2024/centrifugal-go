import { createServer } from 'node:http';
import { isRecord, logId, userId } from './protocol.mjs';
import { Rpa } from './rpa.mjs';
import { createUpstreams } from './upstream.mjs';

const TASK_BODY_LIMIT = 50 * 1024 * 1024;
const PROXY_BODY_LIMIT = 2 * 1024 * 1024;

class InputError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

async function readJson(request, limit) {
  let size = 0;
  const chunks = [];
  for await (const chunk of request.iterator({ destroyOnReturn: false })) {
    size += chunk.length;
    if (size > limit) {
      request.resume();
      throw new InputError(413, 'Request body too large');
    }
    chunks.push(chunk);
  }
  try {
    return JSON.parse(Buffer.concat(chunks, size));
  } catch {
    throw new InputError(400, 'Invalid JSON');
  }
}

function respond(response, status, payload) {
  response.writeHead(status, { 'Content-Type': 'application/json' });
  response.end(JSON.stringify(payload));
}

function httpServer(handler) {
  return createServer(async (request, response) => {
    try {
      await handler(request, response);
    } catch (error) {
      if (error instanceof InputError) return respond(response, error.status, { message: error.message });
      console.error('RPA request failed', request.method, error.message);
      respond(response, 500, { message: 'RPA upstream unavailable' });
    }
  });
}

function success(response, data) {
  respond(response, 200, { status: 'success', code: 1000, data });
}

const puckUrl = new URL(process.env.APP_HOST_PUCK ?? 'http://127.0.0.1:5200');
const apiUrl = new URL(process.env.CENTRIFUGO_API_URL ?? 'http://centrifugo:8001');
const apiKey = process.env.CENTRIFUGO_API_KEY;
if (!apiKey) throw new Error('CENTRIFUGO_API_KEY is required');
const rpa = new Rpa(createUpstreams(puckUrl, apiUrl, apiKey));

const api = httpServer(async (request, response) => {
  const path = new URL(request.url, 'http://localhost').pathname;
  if (request.method === 'GET' && path === '/common/health') return success(response, 'OK');
  const sharedRoute = path === '/chat-bot/push/message';
  if (request.method !== 'POST' || (path !== '/rpa/push/task' && !sharedRoute)) return respond(response, 404, { message: 'Not found' });

  const body = await readJson(request, TASK_BODY_LIMIT);
  if (sharedRoute && (body?.gateway !== 'rpa' || body?.event !== 'rpa.task')) return respond(response, 404, { message: 'Not found' });
  const command = sharedRoute ? body.data : body;
  const accountId = userId(command?.data?.jk_user_id);
  if (!isRecord(command?.data) || !accountId || typeof command.event_type !== 'string' || !command.event_type ||
    (sharedRoute && body.room !== 'rpa_' + accountId)) {
    return respond(response, 500, { status: 'failed', code: 500, data: { message: 'invalid RPA task or room' } });
  }
  const trace = logId(body.log_id || command.log_id || command.data.log_id);
  return success(response, await rpa.push(accountId, command, trace));
});

// 9704 只在 Compose 私有网络内供 Centrifugo 调用。
const proxy = httpServer(async (request, response) => {
  const path = new URL(request.url, 'http://localhost').pathname;
  if (request.method !== 'POST' || !['/connect', '/refresh', '/rpc'].includes(path)) {
    return respond(response, 404, { message: 'Not found' });
  }
  const body = await readJson(request, PROXY_BODY_LIMIT);
  if (!isRecord(body)) throw new InputError(400, 'Invalid proxy request');
  if (path === '/connect') return respond(response, 200, await rpa.connect(body));
  if (path === '/refresh') return respond(response, 200, rpa.refresh(body));
  return respond(response, 200, await rpa.rpc(body));
});

api.listen(Number(process.env.RPA_BIND_PORT ?? 9703), '0.0.0.0');
proxy.listen(Number(process.env.RPA_PROXY_PORT ?? 9704), '0.0.0.0');
const timer = setInterval(() => void rpa.sweep(), 1000);

async function shutdown() {
  clearInterval(timer);
  await Promise.all([api, proxy].map((server) => new Promise((resolve) => server.close(resolve))));
  await rpa.close();
}

process.once('SIGINT', shutdown);
process.once('SIGTERM', shutdown);
