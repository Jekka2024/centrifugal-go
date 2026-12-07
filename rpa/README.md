# Centrifugo RPA 本地验证

本项目替代 Jekka Node 的 RPA 长连接和指令派发。Puck 继续负责选设备、预占内存、调度和保存执行结果。对照版本为 Node 远端 `master` 的 `f21329a`。

## 本地启动

需要 Docker Compose 和 Node.js 22.15+。默认接本机 Puck（5200），由 Puck 使用它已有的 Redis。

~~~sh
npm ci
npm start
curl -fsS http://127.0.0.1:9703/common/health
~~~

- 派发地址为 [http://127.0.0.1:9703/rpa/push/task](http://127.0.0.1:9703/rpa/push/task)。单独启动的 Puck 实例可将 `APP_HOST_NUNU` 指向该服务的根地址。Docker Desktop 容器访问主机可用 `host.docker.internal`。
- WebSocket 地址为 `ws://127.0.0.1:9803/connection/websocket`。机器人接入示例见 [rpa-client.mjs](client/rpa-client.mjs)。
- `npm start` 首次生成本地 `.env` 密钥。`APP_HOST_PUCK`、`RPA_PORT`、`CENTRIFUGO_PORT` 可通过环境变量覆盖。服务默认仅绑定本机。
- 停止本项目用 `docker compose down`。

## 机器人接入

1. WebSocket 连接数据带 `access_token`、`jk_user_id`、`device_id`。Puck 确认上线后，连接回复的 `data` 提供原 `rpa.ready` 的身份字段。每次重连都会生成新的 `conn_id` 和 `socket_id`。
2. 通过 RPC 调用 `rpa.status`，上报 `total_memory_mb`、`used_memory_mb`、`available_memory_mb`、`browser_type` 和可选的 `shops`。店铺号保持字符串。Puck 保存成功才返回 `{ saved: true }`，这时设备才可接新指令。
3. 服务端给每条连接分配自己的任务频道。客户端监听该频道的 `publication`，数据沿用 `rpa.task` 的 `event_type` 和 `data`。执行结果仍由机器人向 Puck 的 `POST /api/v1/rpa-task/result` 回报。
4. 登出通过 RPC 调用 `rpa.logout`。发起后暂停接单，保存成功后断开。失败时继续使用现有连接。普通断开由服务查询在线连接后回报 Puck。

## 派发规则

**RUN 和 CONTINUE** 校验账号、已指定的设备和连接、最近 30 秒内已保存的状态，以及指定店铺。**STOP** 仍发给同一条在线连接，状态超过 30 秒也能停止。

`POST /rpa/push/task` 保留原响应格式。`emitted` 表示 Centrifugo 接受发布，`absent` 表示没有符合条件的连接。HTTP 失败由 Puck 按投递未知处理。指令沿用 `task_id`、`rpa_task_log_id` 和 `log_id`。任务频道只即时投递。

原 `/chat-bot/push/message` 中 `gateway` 为 `rpa` 且 `event` 为 `rpa.task` 的请求也可在本地验证。

## 验证

运行 `npm test`。测试启动独立的 Compose 服务和模拟 Puck，机器人通过真实 WebSocket 建连。覆盖鉴权、任务频道隔离、单连接派发、店铺筛选、心跳乱序与超时、登出，以及服务停止和重启。

当前拓扑是一个 RPA 服务和一个 Centrifugo 实例，连接状态和消息发布都使用内存。现有 Socket.IO 机器人需要换成 Centrifugo 客户端。
