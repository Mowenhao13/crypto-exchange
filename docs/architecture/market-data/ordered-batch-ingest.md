# 有序批量提交与自适应 Worker

本文描述 NASDAQ ITCH 多标的重放中的有序批量提交链路，以及基于
`github.com/Yiming1997/agilePool/v2` 的动态 worker 调度。

## 目标

旧链路对每条命令执行一次同步 UDS `Append`：

```text
ITCH message
  -> one command
  -> one UDS request
  -> account transaction
  -> one sequencer round trip
```

热门标的只有一个 stock lane 时，整条链路被单个同步请求串行化。即使继续提高
replay speed，系统也只能达到：

```text
active lanes / command latency
```

本次改动将链路调整为：

```text
ordered ITCH batch
  -> one UDS v2 batch request
  -> adaptive preflight workers
  -> ordered account reservation chunks (pipelined before waiting)
  -> one sequencer SubmitBatch
  -> one contiguous WAL sequence
  -> parallel per-market matching
```

## 顺序不变量

以下顺序在所有层都必须保持一致：

1. ITCH 消息进入同一 stock lane 的顺序。
2. 一个 ITCH 消息展开成多个 Exchange 命令时的顺序。
3. UDS 批量请求中的命令顺序。
4. 账户 reservation batch 的顺序。
5. Sequencer admission 和 WAL index 的顺序。
6. 单个市场 orderbook 的应用顺序。

并行 worker 只执行不改变顺序的预检工作。同一市场的最终 orderbook mutation
仍然由该市场的单写者顺序应用。

## UDS v2 批量协议

单命令请求继续使用协议版本 1，旧 client 保持兼容。

批量请求使用协议版本 2：

```text
request header
  uint32 item count
  repeated:
    uint32 payload length
    payload bytes
```

响应按请求顺序返回每个命令的结果：

```text
batch response version
top-level error message
repeated:
  status
  WAL index
  item error message
```

UDS server 检测到 `BatchAppender` 时调用单次 `AppendBatch`。如果 appender
没有实现批量接口，server 会按顺序回退到逐条 `Append`。

实现位置：

```text
internal/persistence/ingest/uds.go
internal/gateway/http/batch_ingest.go
```

## Gateway 批量预检

Gateway 对 batch 中每条命令并行执行以下只读或可索引化工作：

- command decode 和 market 校验；
- cancel order owner 解析；
- orderbook 只读校验；
- 资金冻结币种、数量、reservation ID 计算。

结果按原命令索引写入 `prepared[i]`，不会因为 goroutine 完成顺序变化而重排。

动态执行池配置：

```text
EXCHANGE_BATCH_POOL_WORKERS=4096
EXCHANGE_BATCH_POOL_BURST_WORKERS=2048
EXCHANGE_BATCH_POOL_QUEUE_DEPTH=65536
EXCHANGE_BATCH_POOL_WARM_WORKERS=64
```

行为：

- batch 任务少时，只启动实际需要的 worker；
- batch 任务大于当前 worker 数时，提交路径可以一次扩展到 2048 个 worker；
- worker 继续受 4096 总容量限制；
- 空闲 worker 会回收，只保留 64 个 warm worker；
- 冷门市场不会创建或长期占用独立 goroutine。

预检任务小于 256 条时在调用 goroutine 内顺序执行；更大的 batch 按 256 条
分段提交，避免为每条微秒级预检创建 goroutine。

## 账户批量冻结

资金预检不再逐条等待 MySQL 事务。Gateway 收集全部 reservation 后调用：

```text
account.Service.ReserveBatch
```

`AccountBatchStore.ReserveBatch` 将 reservation 按输入顺序切成有界 chunk，并在
等待任何结果前连续放入账户单写队列。账户 writer 可以把相邻 chunk 合并为一个或
少量相邻 MySQL transaction：

- 业务错误按单条 reservation 返回；
- 基础设施错误回滚该 transaction；
- 成功和失败结果始终保持原始索引。

实现位置：

```text
internal/account/service.go
internal/storage/mysql/account_batch_store.go
```

## Sequencer SubmitBatch

`Sequencer.SubmitBatch` 将整个命令 batch 作为一个 admission 单元：

1. 校验全部 command；
2. 一次性预占 batch 所需的全部 in-flight 配额；
3. 将 batch 作为一个 `sequenceRequest` 放入有序 ingress ring；
4. 按 slice 顺序分配 authoritative timestamp；
5. 写入同一或相邻 WAL group；
6. 返回与输入完全对齐的 result slice。

任一步在 admission 前失败时，整个 batch 被拒绝。进入 sequencing 后，单个命令
的业务错误通过该命令的 `BatchResult.Err` 返回，不改变其余命令的先后顺序。

实现位置：

```text
internal/sequencer/sequencer.go
```

## ITCH 调度模式

### 静态分区模式

生产 soak 默认使用静态分区计划：

```text
ITCH reader -> per-CPU SPSC rings -> one pinned worker per partition
```

同股固定路由到同一分区并保持 FIFO，跨分区不共享 worker、ring 或命令 limiter。
安装脚本按可用 CPU 数生成计划，systemd 使用：

```text
-partition-plan .../partition-plan.json
-pin-cpus
```

详见 [Static NASDAQ Replay Partitions](replay-partitioning.md)。

### 动态 lane 回退模式

未提供 `-partition-plan` 时，Loader 使用旧的动态 lane 路径，不永久启动每个 lane
的 goroutine。

Lane 规则：

- `-workers` 表示 ordered stock lane 数；
- 每个 `StockLocate` 固定映射到一个 lane；
- 同一 lane 的 ITCH 消息保持原顺序；
- lane 有任务时才提交到 agilePool；
- lane 队列清空后对应 worker 立即归还动态池；
- 冷 lane 不持有等待 goroutine。

回退配置示例：

```text
-speed 100000
-workers 1023
-worker-pool-capacity 4096
-worker-pool-burst 2048
-queue-depth 262144
-batch-size 256
-batch-delay 10ms
-max-inflight-commands 512
```

Lane 数上限为 1023，因为 `engine.OrderIDSequencer` 的 node prefix 是 10 bit，
保留 node `0` 给正常 Exchange 入口后，只剩 `1..1023` 可分配给 replay lanes。
这限制的是 lane 数，不是 batch 预检 worker 数。

## Batch Planner

同一 lane 的 ITCH 消息先由 planner 按顺序转换为命令：

- Add -> GTC place；
- Execute -> IOC place；
- Cancel -> cancel，必要时追加 remainder replacement；
- Delete -> cancel；
- Replace -> cancel + new place；
- 容量淘汰 -> cancel + 后续 place。

Planner 使用 overlay 视图处理同一 batch 内的依赖，例如：

```text
Add order 42
Execute order 42
Cancel remainder of order 42
```

三条消息可以进入同一 UDS batch，但生成命令、result 应用及本地 live-order
状态仍严格按原顺序处理。

实现位置：

```text
cmd/itchreplay/batch.go
```

## 监控指标

Exchange 动态预检池：

```text
crypto_exchange_batch_pool_workers
crypto_exchange_batch_pool_idle_workers
crypto_exchange_batch_pool_queued
crypto_exchange_batch_pool_pending
crypto_exchange_batch_pool_capacity
```

ITCH 动态 lane 池：

```text
crypto_exchange_itch_pool_workers
crypto_exchange_itch_pool_idle_workers
crypto_exchange_itch_pool_queued
crypto_exchange_itch_pool_pending
crypto_exchange_itch_pool_capacity
```

运行状态文件 `status.jsonl` 同时记录：

```text
batches
pool_workers
pool_idle_workers
pool_queued_tasks
pool_pending_tasks
pool_capacity
```

## 已知边界

- 热门市场的批量预检可以并行，但同一市场的 orderbook mutation 不能并行。
- 当前 worker 数证明依赖 `agilePool` 的 submit-driven burst 与 backlog scaler。
- 超大批次会增加账户 writer 合并后的事务大小，需要继续观察事务延迟；当前通过
  单个 chunk 的行数上限和 `EXCHANGE_ACCOUNT_BATCH_SIZE` 双重约束。
- 批量提交延迟按“该批次的全部命令等待同一完成时间”记录到命令延迟直方图。
- `required durability` 没有放宽，WAL 仍然在响应前完成 `fdatasync`。
- 新 loader 的 UDS v2 需要与新 Exchange 一起部署；新 Exchange 仍兼容旧 v1 client。

## 验证

重点测试：

```text
TestUnixSocketOrderedBatchPreservesPayloadOrder
TestSequencerSubmitBatchPreservesContiguousCommandOrder
TestReserveBatchPreservesOrderAndReportsPerRequestErrors
TestAppendBatchPreservesOrderAndSettlesMatchingCommands
TestAppendBatchHandlesHotMarketBatchAbove1024Commands
TestBatchExecutorProcessesLargeBatchInChunks
TestRunWorkersDoesNotStartGoroutinePerColdLane
TestBatchPlannerMaintainsITCHLifecycleOrder
TestReplaySourceSendsAddAndDeleteCommands
```

最终验证：

```text
go test ./...
go test -race -count=1 ./...
go vet ./...
```

