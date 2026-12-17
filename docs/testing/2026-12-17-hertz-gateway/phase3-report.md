# Hertz Gateway Phase 3 验证报告

- 日期：2026-12-18
- 工作树：`/home/halllo/projects/crypto-exchange-worktrees/hertz-gateway`
- 分支：`feat/hertz-gateway`
- 基线提交：`bff890d`
- Go：`go1.26.12 linux/amd64`

## 1. 数据面链路

```text
matching-core Orderbook events
  -> engine.EventQueue
  -> marketdata.Stream
  -> TCP market-event server (:43001)
  -> marketdata ShardFollower
  -> Aggregator projection
  -> single serialization Publisher
  -> Hertz /ws/market/:market | /ws/v1/depth
```

私有回报链路：

```text
marketdata.Stream
  -> privatedata.FeedMarketStream
  -> privatedata.Projector
  -> privatedata.Hub
  -> Hertz /ws/private
```

## 2. 已落地能力

- `matching-core` 订单簿改为 `NewOrderbookWithEventQueue`，真实撮合事件不再丢失。
- 新增只读 public market stream，独立于 WAL replication。
- `marketdata` / `privatedata` 已从 Echo 切换到 Hertz。
- WS 节点统一使用 `standard.NewTransporter`、`NoHijackConnPool=true`、`KeepHijackedConns=true`。
- 行情快照使用 `atomic.Pointer` 发布，REST 默认档位直接返回预序列化 JSON。
- WS 增量新增 `first_update_id`、`final_update_id`、`prev_final_id`。
- 慢消费者队列满后立即移除并断开，不再静默跳序号。
- `privatedata` 使用 `HighWaterEvict` 与有界发送队列。
- `ShardFollower` 在控制面主节点变化时重连新主。

## 3. 测试记录

### 3.1 全仓测试

```bash
cd source/backend-final
go test ./...
go test -race ./...
go vet ./internal/marketdata ./internal/privatedata ./cmd/marketdata ./cmd/privatedata ./cmd/matching-core
```

结果：全部通过。

### 3.2 端到端验证

- `TestHertzMarketWebSocketEndToEnd`
  - 真实 Hertz listener + `adaptor` + gorilla WebSocket
  - 验证首帧 `snapshot`
  - 验证后续 `delta` 的 `U/u/pu`

- `TestMarketStreamTCPFollow`
  - 验证 market stream TCP fan-out 可被消费端接收

- `TestSlowConsumerIsEvictedWithoutBlockingOthers`
  - 验证慢消费者被剔除，快消费者持续接收

### 3.3 扇出基准

命令：

```bash
go test ./internal/marketdata -run '^$' -bench BenchmarkMarketServiceFanout -benchtime=200x -count=1
```

结果：

```text
BenchmarkMarketServiceFanout/connections=1000-32    200  57916 ns/op  12051 B/op  39 allocs/op
BenchmarkMarketServiceFanout/connections=10000-32   200 612357 ns/op  86147 B/op  39 allocs/op
```

说明：

- 这是“单事件进入 Publisher 后向 N 个内存订阅者扇出”的微基准，不是真实 TCP 连接压测。
- 10k 订阅者下约 0.61ms/事件（约 160 万订阅帧/秒的 CPU 理论值），仍需在 staging 用真实 WS 连接复测。
- 未采集 RSS、HeapInuse、GC STW、CPU pprof；因此不能替代 1k/10k 连接的最终验收。

## 4. 已知缺口

1. `privatedata` 目前直接消费 public market stream；余额/提现事件仍需从结算服务接入。
2. `ShardFollower` 的初始重连等待 2 秒，切主窗口内的行情事件需要依赖主节点 stream history 补齐。
3. `marketdata.Stream` 仍有内存历史上限控制缺口，长时间运行需要加 snapshot/index 截断。
4. 尚未执行 K3s staging 的 1k/10k 真实连接、RSS/GC/pprof 与 NASDAQ ITCH 单轮完整回放。
