import { Centrifuge } from 'centrifuge';

// 以同一份登录身份建连。重连时可重新读取当前 token。
export function createRpaClient(url, { getAuth, onReady, onTask, onDisconnect, onError }) {
  const client = new Centrifuge(url, { getData: getAuth, timeout: 15_000 });
  let connected = false;
  client.on('connected', ({ data }) => {
    connected = true;
    onReady?.(data);
  });
  client.on('publication', ({ channel, data }) => {
    if (channel.startsWith('rpa-task:')) onTask?.(data);
  });
  client.on('connecting', (context) => {
    if (!connected) return;
    connected = false;
    onDisconnect?.({ ...context, reconnecting: true });
  });
  client.on('disconnected', (context) => {
    connected = false;
    onDisconnect?.({ ...context, reconnecting: false });
  });
  client.on('error', (context) => onError?.(context));

  return {
    connect: () => client.connect(),
    disconnect: () => client.disconnect(),
    async status(data) {
      return (await client.rpc('rpa.status', data)).data;
    },
    async logout(data = {}) {
      const response = await client.rpc('rpa.logout', data);
      if (response.data?.saved) client.disconnect();
      return response.data;
    },
  };
}
