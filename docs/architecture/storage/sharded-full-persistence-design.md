# 移除 Lightweight 模式与全市场分片持久化链路重构方案

状态：Stage 1-3 已实施

后续第二梯队吞吐改造与验证见：

```text
docs/architecture/market-data/second-tier-throughput-implementation.md
```

本文设计如何彻底移除 `EXCHANGE_LIGHTWEIGHT_MARKETS`（`openLightweightExchangeRuntime`），让 12,056 个 NASDAQ 交易对在单进程内完整跑通 **Event Router -> Durable Outbox -> Clearing / Kafka Dispatcher -> Snapshot** 全链路持久化，同时通过 **按 Shard（分片）复用替代 Per-Market（每市场独立）实例**，将资源开销从 $O(M)$（$M = 12,056$）压缩到 $O(S)$（$S = 16 \sim 32$）。

已落地实现：

- `EXCHANGE_LIGHTWEIGHT_MARKETS` 分支及 `openLightweightExchangeRuntime` 已删除；
- 默认使用固定 FNV-1a 路由，可通过 `EXCHANGE_PARTITION_PLAN` 复用 replay 静态装箱；
- 每个 shard 使用一个 MPSC ingress、一个 Router、一个 Durable Outbox、一个
  MarketData/PrivateData consumer 和按需的 Clearing/Kafka consumer；
- Outbox 唤醒改为多消费者广播，named cursor 使用内存注册表参与截断水位；
- command WAL 恢复改为 shard Bundle 恢复 + 单趟 WAL 回放；
- Sharded Snapshot 使用 Sequencer Barrier + 逐市场 gate 短锁写入固定数量 bundle；
- 12,056 市场、32 shard 的启动/关闭集成测试耗时约 1.5 秒；
- 新增 `crypto.exchange.persistence.shards`、`outbox.backlog.records`、
  Kafka cursor/lag/retry 和 snapshot duration/WAL index 指标。

相关现状与诊断文档：

```text
docs/architecture/storage/account-durable-memory.md
docs/architecture/market-data/ordered-batch-ingest.md
docs/architecture/market-data/projection-backpressure-p99-diagnosis.md
docs/architecture/market-data/sharded-soak-8h-diagnosis-and-speedup.md
docs/architecture/market-data/second-tier-throughput-implementation.md
docs/testing/2026-12-10-sharded-full-persistence-8h-soak/README.md
docs/agent-guides/grafana-nasdaq-replay.md
```

---

## 一、背景与现状问题

### 1.1 为什么必须移除 `lightweight` 模式

当前 [persistence.go](file:///home/halllo-max/.codex/worktrees/multi-symbol-nasdaq/crypto-exchange/source/backend-final/internal/gateway/http/persistence.go#L119-L121) 在启用 `EXCHANGE_LIGHTWEIGHT_MARKETS=true` 时进入 `openLightweightExchangeRuntime(orderIDs, privateData)`：

- **没有传入 `tradePublisher`**，虽然 `NewExchange` 解析了 Kafka publisher，但在 lightweight 分支中完全静默丢弃，无法验证 Kafka 成交投递、MySQL/ClickHouse 消费与端到端 Lag 监控；
- **跳过 Durable Outbox、Event Router、Clearing Consumer 和 Snapshot Manager**，既无法验证崩溃恢复后的至少一次投递与去重语义，也无法截断命令 WAL（启动时要求 `WAL base == 1`，长稳运行 WAL 只能无限增长）；
- 测试链路与真实生产持久化链路分裂成两套代码路径，压测结论不能代表完整持久化架构的真实表现。

### 1.2 为什么不能直接退回当前的普通模式（Per-Market $O(M)$ 灾难）

当前普通模式 `openExchangeRuntime` 为每一个市场 $m \in [1, M]$ 独立创建全套组件。当 $M = 12,056$ 时：

| 组件 | 当前普通模式（Per-Market） | $M = 12,056$ 时的开销 |
| --- | --- | --- |
| Orderbook -> Router 队列 | `12,056` 个 `EventQueue`（每条 `4,096` 槽位 × ~256 B） | 约 **12.3 GiB** 内存 |
| Event Router + 3 条下游队列 | `12,056` 协程 + `36,168` 条 SPSC 队列（`4,096` 槽位） | `12,056` 协程 + 约 **36.9 GiB** 内存 |
| Market-Data / Private-Data 消费者 | `24,112` 协程 | `24,112` 协程 |
| Outbox 写入 + WAL + 锁 + Cursor | `12,056` 协程 + `12,056` 目录/锁/WAL/cursor | **24,112+ FDs**、**36,000+ inodes** |
| Clearing Consumer | `12,056` 协程，每 `10 ms` 轮询一次 WAL | **120 万次/秒** 空轮询 |
| Kafka Dispatcher | `24,112` 协程（`Run` + `readLoop`）+ `12,056` 条 `4,096` chan | `24,112` 协程 + **12.3 GiB** + **12 万次/秒** 轮询 |
| Snapshot Store + Manager | `12,056` 目录 + `12,056` 协程 + `afterCapture` 全量扫描 | 单轮快照触发 $12,056^2 \approx 1.45 \times 10^8$ 次文件头读 |
| 启动恢复 `recoverMarket` | `for _, m := range markets { journal.ReplayMarketFrom(...) }` | 全量扫描命令 WAL **12,056 遍**（$O(M \times \text{WAL})$） |
| **合计（不含 Sequencer）** | **~96,448 协程 / ~61 GiB 队列内存 / 24,112+ FDs** | **单机根本无法启动** |

### 1.3 为什么不能绕过 Outbox 直接同步写 Kafka

- **可用性耦合**：Kafka broker 抖动或不可用时会直接反压阻塞撮合引擎；
- **崩溃丢事件**：撮合完成但尚未收到 Kafka ack 时进程崩溃，事件永久丢失；
- **语义失效**：失去“Kafka `RequireAll` ack 成功后才持久化推进 cursor”的至少一次投递保证与可观测重放能力。

---

## 二、核心设计原则与不变量

1. **基数从 $M$（市场数）彻底解耦为 $S$（持久化分片数）**：
   - 默认 $S = \min(\text{GOMAXPROCS}, 32)$（可通过 `EXCHANGE_PERSISTENCE_SHARDS` 配置，推荐 `16` 或 `32`）；
   - 所有下游组件（Event Router、Durable Outbox、Clearing Consumer、Kafka Dispatcher、Streaming Snapshot Bundle）全部按 $S$ 实例化，冷门市场零常驻 goroutine、零独立目录、零空轮询。
2. **保留单市场严格顺序**：
   - 建立确定性映射 `shardOf(market) -> shardID ∈ [0, S)`；
   - 同一市场的所有事件永远进入同一个 shard 的 ingress ring、同一个 outbox WAL、同一个 clearing consumer、同一个 Kafka dispatcher，并继续以 `event.Market`（`event.Symbol`）作为 Kafka 分区 Key，单市场全局 FIFO 顺序 100% 保持。
3. **严格遵守 `AGENTS.md` 内存消息传递规范**：
   - 多生产者 -> 单消费者（多个市场写入同一个 shard）必须使用有界 `internal/ringbuffer/mpsc`；
   - 单生产者 -> 单消费者（shard router -> 各下游消费线程）使用有界 `internal/ringbuffer/spsc`；
   - 严禁在 SPSC 上并发多写，严禁多个消费者共享同一个单消费者 ring，所有队列必须有界且明确满队策略；
   - 事件入队即所有权转移，传值不可变 `engine.Event`。
4. **保持 Durable Outbox 与 Kafka 故障隔离**：
   - 撮合事件先写入本地 `outbox/shard-<s>` WAL 并 `fdatasync`；
   - Kafka Dispatcher 独立消费 `outbox/shard-<s>` 的命名 cursor；Kafka 长时间宕机仅导致磁盘上的 outbox WAL 增长与 cursor 滞后，**绝不阻塞撮合核心与行情推送**。

---

## 三、总体目标拓扑

```mermaid
flowchart LR
    subgraph Matching["核心撮合层 (M = 12,056 市场)"]
        B1["Orderbooks in Shard s (约 M/S 个)"]
    end

    subgraph Ingress["有界数据面队列 (S 个)"]
        IQ["Shard Ingress Ring s\n(MPSC; 若 Sequencer 分片后可降为 SPSC)"]
    end

    subgraph Router["Shard Event Router (S 协程)"]
        R["ShardRouter s\n分配 TradeID + Fan-out"]
    end

    subgraph Fanout["独立有界下游 SPSC (3 × S)"]
        QMD["marketDataQueue s (SPSC)"]
        QOB["outboxQueue s (SPSC)"]
        QPD["privateDataQueue s (SPSC)"]
    end

    subgraph Live["实时推送 (2 × S 协程)"]
        MD["MarketData Aggregator"]
        PD["PrivateData Projector"]
    end

    subgraph Durable["分片 Durable Outbox (S 目录 / S WAL)"]
        OW["OutboxWriter s\nAppendBatch + Event-Driven Wake"]
        WAL[("outbox/shard-s/events\n+ cursor(clearing)\n+ cursors/kafka-shard-s")]
    end

    subgraph Consumers["异步持久消费者 (2 × S 协程)"]
        CL["ClearingConsumer s\n(asyncClearing=true 时执行)"]
        KD["KafkaDispatcher s\nRequireAll Ack -> AckThrough"]
    end

    B1 --> IQ --> R
    R --> QMD --> MD
    R --> QPD --> PD
    R --> QOB --> OW --> WAL
    WAL -.->|"Event Wake"| CL
    WAL -.->|"Event Wake"| KD
```

### 分片路由策略（冷热均衡）

- **默认策略**：使用固定种子 FNV-1a 64-bit 哈希 `fnv64a(market) % S`，保证重启后同一市场始终落回同一个 `shard-<s>`（与历史 outbox cursor 和 snapshot bundle 对齐）。
- **静态分区计划策略（推荐用于 NASDAQ 全标的）**：支持读取与 `itchreplay` 同源的 `EXCHANGE_PARTITION_PLAN`（`partition-plan.json`），直接复用已有的热点均衡分配表，确保 `NVDA`、`QQQ`、`TSLA`、`AMZN` 等超高频标的分散到不同 shard，避免单 shard outbox WAL 写热点。
- **不变量校验**：在 `data/outbox/shards.meta` 中持久化 `shard_count` 与路由策略摘要；重启时若检测到 `S` 发生变化且仍有未消费的 outbox 记录，强制拒绝启动或要求先执行 drain/migration，防止旧 shard 未投递事件被遗漏。

---

## 四、各子系统详细改造方案

### 4.1 Event Queue 与 Shard Event Router（替代 12,056 个 Router）

1. **Orderbook 事件发射适配**：
   - `engine.Orderbook` 当前通过 `*engine.EventQueue`（内部为 SPSC）发送事件。为兼容多市场并发写入同一 shard，将其抽象为轻量接口 `engine.EventSink`（`Publish(engine.Event)` / `PublishContext(ctx, engine.Event)`）：
     - **阶段一（零改动 Sequencer）**：每个 shard 创建一个有界 **MPSC** 队列 `eventstream.MPSCQueue[engine.Event]`（基于 `internal/ringbuffer/mpsc`，容量 `8,192`），shard 内所有 ~377 个 Orderbook 共享该 MPSC 作为生产者；
     - **阶段二（可选，合并 Sequencer Market 协程）**：将 `sequencer` 的 `12,056` 个 `Market` 协程合并为 `S` 个单线程 `Shard` 执行协程（每个协程串行处理所辖 ~377 个订单簿，单写者原则不变且直接省去 `12,056` 个协程与 ~155 MB 栈内存），此时每个 shard 只有一个生产者，ingress 队列可自然降级为纯 **SPSC**。
2. **ShardRouter 职责**（共 $S$ 个 goroutine）：
   - 唯一消费者，批量 `Drain`（最多 `64` 条）取出事件；
   - 对 `EventKindTrade` 且 `TradeID == 0` 的事件通过 `orderIDs.NextTradeID()` 分配全局递增 `TradeID`；
   - 分别扇出到 3 条独立的**有界 SPSC** 队列：`marketDataQueue[s]`（容量 `2,048`）、`outboxQueue[s]`（容量 `4,096`）、`privateDataQueue[s]`（容量 `2,048`）。
3. **背压与满队策略**：
   - `outboxQueue[s]`：阻塞背压（保证已成交事件绝不静默丢弃；由于 `OutboxWriter` 只写本地磁盘 WAL 而不依赖 Kafka，正常磁盘下不会阻塞）；
   - `marketDataQueue[s]` / `privateDataQueue[s]`：与现有一致采用阻塞背压（或对实时 WebSocket 推送可配置有界丢弃 + 客户端重拉快照机制，避免慢前端拖慢核心）。

### 4.2 分片 Durable Outbox（替代 12,056 个 Outbox 目录）

目录布局从 `data/outbox/<12056 markets>/` 收敛为：

```text
data/outbox/
├── shards.meta
├── shard-00/
│   ├── outbox.lock
│   ├── events/                 # WAL segments (64 MB/seg)
│   ├── cursor                  # clearing 默认游标（或 sync 模式自动推进）
│   └── cursors/
│       └── kafka-trade-events  # Kafka dispatcher 持久游标
├── shard-01/
...
└── shard-31/
```

关键改造点（位于 `internal/persistence/outbox/outbox.go`）：

1. **事件驱动广播唤醒（彻底消除冷市场 10ms/100ms 轮询）**：
   - 将当前只能唤醒单个消费者的 `notify chan struct{}`（buffer=1）升级为**多消费者广播机制**（受 mutex 保护的关闭-重建 channel，每次 `Append` / `AppendBatch` 写入 WAL 后关闭旧 channel 并替换新 channel，同时原子更新 `lastIndex`）；
   - `clearing.Consumer` 与 `kafka.Dispatcher` 通过 `outbox.WaitAfter(ctx, readAfter)` 挂起等待；无新事件时 **CPU 与磁盘读均为 0**，有新事件时亚毫秒级唤醒（取代原先 `100ms` 轮询延迟）。
2. **内存化 Cursor 跟踪与节流 WAL 截断**：
   - `Outbox` 内部维护 `namedCursors map[string]*Cursor` 的内存注册表；
   - `TruncateConsumed()` 不再每次 flush 都调用 `os.ReadDir` 并逐个从磁盘重读 cursor 文件，而是直接取内存中所有已注册 cursor 与默认 cursor 的最小值，并按时间/条数节流（例如每 `1s` 或每前进 `4,096` 条记录才尝试截断旧 WAL segment）。
3. **Outbox 写入批量化与过滤优化**：
   - `runOutboxConsumer`（共 $S$ 协程）从 `outboxQueue[s]` 批量攒取最多 `256` 条事件（或 `1 ms`）执行单次 `AppendBatch`，复用 WAL group commit，大幅降低 `fdatasync` 频率；
   - **事件过滤边界**：
     - `EventKindTrade`：必须落盘（Kafka 成交投递与异步清算共同依赖）；
     - 终态 `EventKindOrderState`（`Filled/Canceled/Expired/Rejected`）：当 `EXCHANGE_ASYNC_ACCOUNT_CLEARING=true` 时必须落盘（供 `clearing.Consumer` 释放终态残余冻结）；
     - 非终态 `EventKindOrderState`（`Accepted` / `PartiallyFilled`）：Kafka Dispatcher 会直接忽略，`clearing.Consumer` 在 `privateData == nil` 或同步余额推送下也不做资金变更。可在 `OutboxOptions` 中提供 `PersistNonTerminalOrderStates bool`（默认对有需要时开启，高吞吐回放可关闭，能直接削减 **50% ~ 80%** 的 Outbox WAL 写入量！）。
   - **同步清算与默认 Cursor 协调**：
     - 当 `EXCHANGE_ASYNC_ACCOUNT_CLEARING=false`（当前默认在 Gateway 同步调用 `Reserve/Release/SettleTrades`）且启用 Kafka Dispatcher 时，如果不再启动冗余的 `clearing.Consumer` 重复回放，应开启 `DispatcherOptions.AckSourceThrough = true`（代码已有该字段，见 [dispatcher.go](file:///home/halllo-max/.codex/worktrees/multi-symbol-nasdaq/crypto-exchange/source/backend-final/internal/messaging/kafka/dispatcher.go#L30)），确保默认游标同步推进、Outbox WAL 段能正常被 `TruncateConsumed()` 回收。

### 4.3 分片 Kafka Dispatcher（替代 12,056 个 Dispatcher）

改造 [internal/messaging/kafka/dispatcher.go](file:///home/halllo-max/.codex/worktrees/multi-symbol-nasdaq/crypto-exchange/source/backend-final/internal/messaging/kafka/dispatcher.go)：

1. **基数收敛为 $S$**：
   - 将结构体中的 `market string` 泛化为 `scope string`（如 `shard-00`），每条 `outbox.Record` 自带 `record.Event.Market`；
   - `trade.FromEngine(record.Event)` 与 `publisher.Publish` 原生按 `event.Symbol = record.Event.Market` 编码并通过 `kafkago.Hash{}` 分区，**同一交易对在 Kafka Topic 中天然落入同一 Partition 且保持严格有序**。
2. **减少协程数与队列内存**：
   - 将每个 Dispatcher 的 `readLoop` + `Run` 双协程合并为单协程状态机（`outbox.WaitAfter` + `ReadAfter` 批量拉取 -> 过滤 `Trade` -> 攒批发布 -> `AckThrough`），协程数从 `24,112` 降至 **`S`（16~32）**，彻底省去 `12,056` 条 `4,096` 容量的 `chan outbox.Record`（省下 **12.3 GiB** 内存）。
3. **至少一次投递与故障退避**：
   - 保持 `RequiredAcks: kafkago.RequireAll`；
   - 仅在 `publisher.Publish(ctx, trades)` 返回 `nil` 后才调用 `d.cursor.AckThrough(lastIndex)`；
   - 当 Kafka 不可用时，执行指数退避重试（`200ms -> 5s` 上限），绝不推进 cursor，且新增 Prometheus 指标 `crypto_exchange_outbox_kafka_lag`（`sum(lastIndex - kafkaCursor)`）与 `crypto_exchange_kafka_dispatch_retries_total` 暴露到 Grafana。
4. **纯非成交批次的快速游标推进**：
   - 当拉取的 `records` 中全是订单状态事件（`len(trades) == 0`）时，无需调用 Kafka，直接批量推进 `cursor.AckThrough(lastIndex)`，避免冷时段 cursor 滞后阻塞 WAL 回收。

### 4.4 分片流式 Snapshot 与单趟启动恢复（替代 12,056 个 Store/Manager）

复用仓库已实现的 **Bundle V2 / V4 流式快照格式**（[stream.go](file:///home/halllo-max/.codex/worktrees/multi-symbol-nasdaq/crypto-exchange/source/backend-final/internal/persistence/snapshot/stream.go)，单文件支持最多 `1,000,000` 个市场）改造快照与恢复：

1. **目录结构**：
   ```text
   data/snapshots/
   ├── shard-00/
   │   ├── bundle.v2
   │   ├── bundle.v2.manifest.json
   │   └── bundle.v2.prev          # 原子切换前的上一份完整备份
   ...
   └── shard-31/
   ```
2. **零双倍内存的分片流式快照（默认内置模式）**：
   - 用 1 个全局 `ShardedSnapshotCoordinator`（驱动最多 `min(S, 4)` 个并发快照 worker）替代 `12,056` 个 `snapshot.Manager` 协程；
   - 对 shard `s` 内的每个市场 `m`：
     - 仅短暂持有该单个市场的 `worker.Gate().Lock()`（微秒级），捕获轻量 detached `BookSnapshot` 与当前 `walIndex` 后立刻释放锁（**空订单簿只写 40 字节头，无任何堆分配**）；
     - 逐市场流式写入 `shard-<s>/bundle.v2.tmp` -> `fsync` -> 原子 `rename` -> 写 `manifest.json` -> 目录 `fsync`；
   - **避免全进程双倍内存**：不再像进程内 `ShadowSnapshotter` 那样常驻第二套完整的 12,056 个内存 Orderbook；同时保留 `EXCHANGE_SHADOW_SNAPSHOT_EXTERNAL=true` 供独立旁路快照进程使用。
3. **内存化 WAL 截断水位（消除 $O(M^2)$ 磁盘扫描）**：
   - `ShardedSnapshotTruncator` 在内存中维护 `shardMinWALIndex[0..S-1]`（每个 shard 的 `minWALIndex = min_{m in shard s}(marketWALIndex[m])`）；
   - 每完成一个 shard 快照只需 $O(S)$（32 次整数比较）求全局最小水位 `globalMin`，若所有 shard 均已产出快照且 `globalMin > lastTruncated`，立即调用 `journal.TruncateBefore(globalMin + 1)`。
4. **单趟并行启动恢复（$O(M \times \text{WAL}) \to O(1 \times \text{WAL})$）**：
   - 步骤 1：并行读取 `S` 个 `shard-<s>/bundle.v2`（`ReadBundleStream` 直接填充 `books[market]`，并记录 `restoredIndex[market]` 与 `orderIDs.Observe(...)`），算出 `minRestoredIndex = min_m(restoredIndex[m])`；
   - 步骤 2：对 `command.Journal` 执行 **唯一一次顺序回放** `journal.ReplayFrom(minRestoredIndex + 1)`：
     - 同步调用 `orderIDs.Observe(cmd.OrderID)`；
     - 若 `index <= restoredIndex[cmd.Market]` 则跳过，否则直接路由至 `books[cmd.Market]` 执行确定性 apply；
   - 步骤 3：并行扫描 `S` 个 `outbox/shard-<s>` 的未消费尾部（`observeOutboxTradeIDs`），恢复 `TradeID` 高水位。

---

## 五、资源预算对比（$M = 12,056$ 市场，$S = 32$ 分片）

| 资源项 | 原普通模式（Per-Market） | 新分片完整持久化模式（$S = 32$） | 改善倍数 |
| --- | ---: | ---: | ---: |
| 持久化/事件/Kafka/快照常驻协程 | `~96,448` | **`~192`**（Router 32 + MD 32 + PD 32 + Outbox 32 + Clearing/Kafka 64） | **~500x** |
| 内存队列总占用 | `~61 GiB` | **`~80 MiB`**（32 MPSC + 96 SPSC） | **~780x** |
| Outbox/Snapshot 文件描述符（FDs） | `24,112+` | **`~128`** | **~190x** |
| 磁盘目录与元文件数 | `48,000+` | **`~160`** | **~300x** |
| 冷门市场空轮询磁盘扫描 | `~1,320,000 次/秒` | **`0`**（事件驱动唤醒） | 彻底消除 |
| 快照截断检查磁盘读 | `1.45 × 10^8 次/轮` | **`0`**（内存维护 32 元素水位数组） | 彻底消除 |
| 崩溃重启 WAL 回放遍数 | `12,056 遍` | **`1 遍`** | **12,056x** |

---

## 六、移除 `lightweight` 模式清理清单

1. **代码移除**：
   - 删除 `internal/gateway/http/persistence.go` 中的 `openLightweightExchangeRuntime`、`lightweightEventQueueCapacity` 及 `if envBoolOrDefault("EXCHANGE_LIGHTWEIGHT_MARKETS", false)` 分支；
   - 统一入口 `openExchangeRuntime(orderIDs, accounts, tradePublisher, privateData)` 始终接入分片 Outbox、Kafka Dispatcher 与分片 Bundle Snapshot；
   - 若外部环境变量仍传入已废弃的 `EXCHANGE_LIGHTWEIGHT_MARKETS=true`，启动时打印明确的 `WARN` 提示已统一迁移至分片完整持久化模式（或报错提示移除）。
2. **部署与脚本清理**：
   - `deploy/soak/soak.env.example`、`deploy/soak/install.sh`：移除 `EXCHANGE_LIGHTWEIGHT_MARKETS` 与 `EXCHANGE_LIGHTWEIGHT_EVENT_QUEUE`，新增 `EXCHANGE_PERSISTENCE_SHARDS=32` 与 `EXCHANGE_OUTBOX_PERSIST_NON_TERMINAL_ORDERS=false`。
3. **监控补充**：
   - 新增 Grafana 面板/指标：
     - `crypto_exchange_outbox_backlog_records`（按 shard 聚合总未消费记录）
     - `crypto_exchange_kafka_dispatcher_published_trades_total` / `retries_total` / `cursor_lag`
     - `crypto_exchange_snapshot_last_duration_seconds` / `snapshot_wal_index`

---

## 七、分阶段实施与验证计划

严格按 `AGENTS.md` 开发规范，每阶段在独立 `feat/*` 分支与 `~/projects/crypto-exchange-worktrees/<name>` 工作树实施并合并至 `staging` 压测：

1. **Stage 1（Outbox 事件唤醒 + 分片多市场支持 + 节流截断）**：
   - 改造 `internal/persistence/outbox` 支持广播 `WaitAfter` 与内存 cursor 集合；
   - 改造 `internal/messaging/kafka/dispatcher.go` 为单协程分片模型（保留 `RequireAll` ack-before-cursor）；
   - 单测覆盖：多市场混写同一 outbox 分片、Kafka 宕机期间断流恢复不丢不乱序、重启后从 cursor 续传。
2. **Stage 2（Shard Event Router + 分片流式 Snapshot + 单趟恢复）**：
   - 实现 `internal/eventrouter` 分片路由（MPSC 入口 -> 3×SPSC 扇出，遵守所有 `AGENTS.md` ringbuffer 规则）；
   - 实现 `ShardedSnapshotCoordinator`、`ShardedSnapshotTruncator` 与单趟 `recoverFromShardedBundles`；
   - 单测覆盖：12,056 空/非空市场快照写入与单趟恢复一致性、WAL 截断后重启恢复。
3. **Stage 3（移除 `lightweight` 模式 + 全链路压测与故障注入）**：
   - 移除 `openLightweightExchangeRuntime`，全量跑 `go test -race -count=1 ./...` 与 `go vet ./...`；
   - **Benchmark & Profile**：对比改造前后吞吐、p50/p99、alloc/op、GC、CPU、RSS、FD 数，归档至 `docs/testing/<date>-sharded-full-persistence/`；
   - **故障注入验证**：
     - 压测期间 `systemctl stop crypto-exchange-kafka` 60 秒 -> 验证撮合 p99 不抖动、outbox backlog 上升、重启 Kafka 后全部成交零丢失追平至 MySQL/ClickHouse；
     - `kill -9` 强杀 `crypto-exchange` -> 验证从分片 Bundle Snapshot + Command WAL 单趟恢复 + Account WAL + Outbox Cursor 恢复后订单簿、账户余额、Kafka 投递三方一致；
   - **线性一致性范围（Porcupine）**：确认命令 WAL 与账户 WAL 线性化点不变，在多市场并发下通过现有 Porcupine 线性一致性压力测试。
