# Private Data WebSocket Demo

## Goal

公共行情 WebSocket 只广播市场聚合数据。私有数据通道按认证用户隔离，实时发送：

- 订单状态与剩余数量
- 用户成交回报
- 可用、冻结和总余额
- 提现状态机变化

## Data Flow

```text
Matching Core
  -> engine.EventQueue (SPSC)
  -> market event router
       -> market-data queue
       -> outbox queue
       -> private-data queue -> per-user projection -> private Hub

Outbox
  -> clearing consumer
       -> account settlement / reservation release
       -> balance query -> private Hub

Funding state machine
  -> transition observer
       -> withdrawal update + balance query -> private Hub

private Hub
  -> per-user, per-connection bounded WebSocket queue
```

订单和成交回报不依赖清算数据库是否可用。它们从撮合事件 router 的独立
private-data 下游队列产生。余额事件依赖账户状态已经发生变化，因此由清算或
funding 状态机投影。

## Endpoint

```text
GET /ws/private
```

浏览器示例：

```js
const topics = "orders,trades,balances,withdrawals";
const socket = new WebSocket(
  `ws://localhost:3002/ws/private?access_token=${encodeURIComponent(token)}&topics=${topics}`
);
```

非浏览器客户端也可以使用现有认证头：

```text
Authorization: Bearer <JWT>
X-API-Key: <API key secret>
```

API key 必须拥有对应读取权限：

- `orders`、`trades`：`order:read`
- `balances`、`withdrawals`：`account:read`

查询参数认证主要是浏览器 demo 的过渡方案。生产环境应改为短期 WebSocket
ticket 或安全的子协议，避免 token 出现在代理和访问日志中。

## Protocol

连接建立后先发送 `ready`，其中的 `sequence` 是用户私有事件的当前序号：

```json
{
  "type": "ready",
  "user_id": 7,
  "sequence": 42,
  "timestamp_unix_millis": 1796285000000,
  "ready": {
    "user_id": 7,
    "topics": ["orders", "trades", "balances", "withdrawals"]
  }
}
```

订单更新：

```json
{
  "type": "order",
  "user_id": 7,
  "sequence": 43,
  "timestamp_unix_millis": 1796285000100,
  "order": {
    "order_id": "123456789",
    "market": "ETH",
    "side": "buy",
    "type": "LIMIT",
    "status": "OPEN",
    "price": "9000.00000000",
    "price_ticks": "900000000000",
    "original_size": "2.00000000",
    "remaining_size": "2.00000000",
    "filled_size": "0.00000000",
    "original_qty_lots": "200000000",
    "remaining_qty_lots": "200000000",
    "filled_qty_lots": "0",
    "price_scale": 8,
    "qty_scale": 8,
    "quote_scale": 6,
    "scale_version": 1,
    "quantity_unit": "BASE",
    "time_in_force": "GTC",
    "termination_reason": "NONE",
    "engine_sequence": 18,
    "created_at_unix_millis": 1796285000000,
    "updated_at_unix_millis": 1796285000100
  }
}
```

成交回报包含用户自己的订单、买卖方向以及 `maker`/`taker` 角色：

```json
{
  "type": "trade",
  "user_id": 7,
  "sequence": 44,
  "timestamp_unix_millis": 1796285000200,
  "trade": {
    "trade_id": "987654321",
    "order_id": "123456789",
    "market": "ETH",
    "side": "buy",
    "liquidity_role": "taker",
    "price": "9000.00000000",
    "size": "2.00000000",
    "price_ticks": "900000000000",
    "qty_lots": "200000000",
    "quote_units": "18000000000",
    "price_scale": 8,
    "qty_scale": 8,
    "quote_scale": 6,
    "scale_version": 1,
    "engine_sequence": 19,
    "timestamp_unix_millis": 1796285000200
  }
}
```

余额使用最小资产单位的十进制字符串，避免 JSON 浮点精度损失：

```json
{
  "type": "balance",
  "user_id": 7,
  "sequence": 45,
  "timestamp_unix_millis": 1796285000300,
  "balance": {
    "currency": "USDT",
    "available": "199998000000",
    "frozen": "2000000",
    "total": "200000000000",
    "updated_at_unix_millis": 1796285000300
  }
}
```

提现：

```json
{
  "type": "withdrawal",
  "user_id": 7,
  "sequence": 46,
  "timestamp_unix_millis": 1796285000400,
  "withdrawal": {
    "request_id": "fund_...",
    "currency": "USDT",
    "amount": "250000",
    "network": "MOCK",
    "status": "COMPLETED",
    "provider": "mock",
    "created_at_unix_millis": 1796285000000,
    "updated_at_unix_millis": 1796285000400
  }
}
```

## Ordering And Backpressure

- 发布线性化点：`Hub.publish` 在同一用户锁内分配序号并把消息写入各订阅队列。
- 同一市场的订单/成交事件由该市场 private-data consumer 串行消费，保持撮合事件顺序。
- 不同市场之间不定义全局撮合顺序；用户级 `sequence` 是 Hub 实际发布顺序。
- 每条连接使用独立有界 channel。慢消费者队列满时，仅断开该连接，不阻塞其他用户。
- topic 过滤客户端会看到未订阅 topic 造成的用户级序号间隙。
- `sequence` 目前只存在于进程内，重启后从零开始；重连后应通过 REST 获取权威快照。

## Current Limitations

- 尚无私有事件回放、断线续传和跨节点用户路由。
- 提现状态 observer 与余额查询仍同步运行；后续应改为独立有界 fan-out/worker。
- 余额查询在清算消费路径上执行，海量成交下会增加账户读压力。
- JSON 序列化仍是主要 CPU 和分配来源。
- 前端尚未接入私有 WebSocket 的订单、成交和余额状态展示。

## Verification

- 私有 Hub 用户隔离、topic 过滤、并发序号和慢消费者测试。
- 真实订单、撮合、清算和提现流程的 WebSocket 集成测试。
- 全量 `go test -race ./...`。
- Hub 吞吐、分配、CPU/heap profile 和 GC/RSS 记录。
