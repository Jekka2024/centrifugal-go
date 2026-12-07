import { isRecord } from './protocol.mjs';

async function post(base, path, data, timeout, headers) {
  const response = await fetch(new URL(path, base), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', ...headers },
    body: JSON.stringify(data),
    redirect: 'error',
    signal: AbortSignal.timeout(timeout),
  });
  if (!response.ok) {
    await response.body.cancel();
    throw new Error('Upstream status ' + response.status);
  }
  return response.json();
}

export function createUpstreams(puckUrl, centrifugoUrl, apiKey) {
  return {
    async saveEvent(event, accessToken) {
      try {
        const response = await post(puckUrl, '/api/v1/internal/rpa-client/event', event, 10_000, { 'JEKKA-ACCESS-TOKEN': accessToken });
        if (response?.code === 10000 && response.data?.saved === true) return true;
        console.warn('RPA event rejected', event.kind, event.log_id, response?.code, response?.data?.error_code);
      } catch (error) {
        console.warn('RPA event unavailable', event.kind, event.log_id, error.name);
      }
      return false;
    },
    async centrifugo(method, params) {
      const response = await post(centrifugoUrl, '/api/' + method, params, 2500, { 'X-API-Key': apiKey });
      if (response?.error || !isRecord(response?.result)) {
        throw new Error('Centrifugo ' + method + ' failed (' + (response?.error?.code ?? 'unexpected response') + ')');
      }
      return response.result;
    },
  };
}
