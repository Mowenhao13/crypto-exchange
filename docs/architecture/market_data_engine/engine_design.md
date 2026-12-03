## 行情引擎 V2 设计

### 核心数据流

每个交易对拥有独立的撮合事件队列、router、行情消费者和 outbox 消费者：

```text
Matching Core
    -> engine.EventQueue (SPSC)
    -> market event router (唯一消费者)
        -> market-data queue (SPSC) -> market-data goroutine -> market aggregator
        -> outbox queue      (SPSC) -> outbox goroutine      -> Outbox WAL

market aggregator
    -> per-market RWMutex
    -> snapshot / delta
    -> Hub -> WebSocket
```

撮合核心仍然是事件生产者。行情、清算和持久化都不能直接读取撮合内部可变订单簿。

### 内存消息传递规范

- 数据面使用 `internal/ringbuffer/spsc`，不把 `chan` 作为高频队列主体。
- `chan struct{}` 只承担等待、唤醒和取消，不承载事件值。
- 每个 SPSC 队列严格只有一个生产者和一个消费者。
- 所有队列有界，队列满时采用阻塞背压。
- 入队即发生所有权转移，调用方不得在入队后修改事件值。
- 广播使用每个消费者独立队列，不共享同一个单消费者 ring。

通用队列位于 `internal/eventstream`：

- 入队线性化点：`spsc.Ring.TryPush` 成功发布尾部序号。
- 出队线性化点：`spsc.Ring.TryPop` 成功推进头部序号。
- 上游 `engine.EventQueue` 由 router 独占消费。
- 下游行情队列由行情 goroutine 独占消费。
- 下游 outbox 队列由 outbox goroutine 独占消费。

### Event Router

每个市场运行一个 router goroutine：

1. 独占读取该市场的撮合事件 SPSC 队列。
2. 对成交事件分配一次 trade ID。
3. 将同一个不可变事件值依次写入行情队列和 outbox 队列。
4. 任一队列满时停止读取上游，形成阻塞背压。

fan-out 不保证两个下游队列在同一个时刻完成入队，但保证：

- 两个下游看到相同的 trade ID。
- 单个下游内部保持上游事件顺序。
- 每个市场的事件序号顺序不变。

Porcupine 验证范围：

- `spsc.Ring` 的并发 push/pop 历史由现有 ring 线性一致性测试覆盖。
- `eventstream.Queue` 验证 FIFO、有界性、阻塞背压和取消。
- router 验证两个下游的事件序号序列完全一致，且 trade ID 只分配一次。
- 跨两个独立 SPSC 队列不定义一个全局同时入队线性化点。

### 每市场独立聚合器

`Aggregator` 使用 `sync.Map` 保存交易对到 `marketAggregator` 的映射。每个 `marketAggregator` 有自己的 `RWMutex`：

- 行情更新只锁对应市场。
- 快照只读对应市场。
- 新订阅在对应市场读锁内完成订阅和快照边界建立。
- 不同市场之间不共享行情状态写锁。

在网关中，每个市场有独立的 market-data 消费 goroutine。该 goroutine 是所属市场 `Aggregator.Apply` 的唯一实时调用者。

### 价格索引：Treap + Map

V1 快照会遍历并排序全部价格 map，复杂度为 `O(P log P)`。V2 与底层订单簿采用相同的索引形状：

- map：价格到价格节点，支持 `O(1)` 定位和数量更新。
- treap：按买卖方向维护价格优先顺序，更新和删除期望 `O(log P)`。
- 买盘从高到低、卖盘从低到高遍历。
- Top-N 快照只遍历前 N 个价格节点，复杂度为 `O(height + N)`，不再排序全量 map。

行情聚合器不直接读取撮合核心内部的 treap，因为那会把行情消费者与撮合可变状态和锁生命周期耦合。V2 在行情侧镜像同样的 treap+map 数据结构，保持事件投影独立。

### 状态模型

每个市场维护：

- `sequence`：最近应用的撮合事件序号。
- `orders`：活动订单 ID 到方向、价格和剩余数量。
- `bids/asks`：`priceBook` Treap+map 聚合盘口。
- `bestBid/bestAsk`：最优价缓存。
- `ticker`：最新价、最优价、高低价、成交量和成交额。
- `candles`：有序分钟索引和有限 OHLCV 历史。

订单状态规则：

- `ACCEPTED` 不进入盘口。
- `OPEN`、`PARTIALLY_FILLED` 按订单 ID 做绝对值更新。
- 同订单同价格数量变化只应用差值。
- `FILLED`、`CANCELED`、`EXPIRED`、`REJECTED` 从盘口删除。
- `TRADE` 更新成交统计和 K 线，盘口数量由订单状态事件更新。

### 快照与增量

- `snapshot`：Ticker、Top-N 买卖盘和最近 K 线。
- `delta`：事件序号、最新 Ticker、可选盘口增量和成交。
- 新 WebSocket 连接先订阅，再生成快照。
- 快照序号之前的缓冲增量会被跳过。
- 客户端发现序号缺口时重新连接并获取快照。

### 发布订阅

- Hub 按交易对维护独立订阅者集合。
- 每个客户端有独立缓冲 channel。
- 广播采用非阻塞发送。
- 客户端过慢时记录丢弃次数，不阻塞 router、聚合器和其他客户端。

### 对外接口

- `GET /market/:market/snapshot?depth=20`
- `GET /ws/market/:market?depth=20`

### 当前限制

- ticker 高低价和成交量仍是进程启动后的累计值，不是严格滚动 24 小时窗口。
- 行情统计数据没有持久化，服务重启后只从订单簿和历史成交快照恢复有限状态。
- 两个下游 SPSC 队列满时都会向 router 和撮合核心传播背压。
- 当前消息仍使用 JSON，WebSocket 广播分配和序列化成本高于二进制协议。
- 尚未实现跨节点行情汇聚和分布式序号。

### 测试要求

- 全量 `go test -race ./...`。
- router 独立队列和 fan-out 顺序测试。
- 不同市场锁互不阻塞测试。
- 使用同一随机订单/撤单/成交事件流，对真实 `Orderbook` 聚合盘口和 `Aggregator` 快照做逐事件差分测试。
- 1k、10k、100k 事件吞吐、分配、p50/p99 延迟。
- CPU、heap profile、GC 轨迹和最大 RSS。
- 与 V1 的吞吐、分配和快照耗时分档对比。
