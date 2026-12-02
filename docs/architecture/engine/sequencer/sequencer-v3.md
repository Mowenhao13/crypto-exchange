# Sequencer v3: Bounded MPSC Ingress and Reused Buffers

状态：已实现

日期：2026-12-02

上游讨论：`improve.md`

## 1. 范围

v3 在 v2 的单向流水线上继续处理 `improve.md` 中剩余的入口队列和分配热点：

1. 将 `Submit -> Stage 1` 的 Go channel 替换为定长 MPSC RingBuffer。
2. 预分配并复用定序批次、响应 channel 和命令编码缓冲。
3. 在 record 数量和编码字节数两个水位上限制 WAL commit batch。
4. 保留 v2 的同步完成语义、admission control、WAL-before-apply 和 per-market
   single-writer 不变量。

没有改变 `Submit` 的接口语义：

> 返回成功时，命令已经 durable，且目标 market 已完成应用。

## 2. 入口 RingBuffer

入口使用 `internal/ringbuffer/mpsc` 的有界队列。队列采用 slot sequence 发布
协议：

1. Producer 用 CAS 预留 `enqueue` 位置。
2. Producer 写入 slot value，再发布 slot sequence。
3. 唯一 consumer 从 `dequeue` 位置按预留顺序读取。

因此多个 `Submit` goroutine 可以并发入队，但 Stage 1 看到的顺序是 slot 预留
顺序。若预留位置的 producer 被调度暂停，后续 slot 可以继续发布，但 consumer
不会跳过这个位置。消费结果因此分为：

- `DequeueReady`：队首值已经发布。
- `DequeueEmpty`：没有已预留的队首值。
- `DequeuePending`：队首位置已预留但尚未发布，consumer 必须等待通知，不能把
  它当成空队列。

队列容量向上取整为 2 的幂。满载时 `TryEnqueue` 立即返回失败，`Submit` 返回
`ErrOverloaded`，不会把大量 goroutine 堆在核心等待队列中。只有
`enqueue-dequeue >= capacity` 才报告满载；并发预留造成的临时 slot 状态变化
会在 producer 内重试，避免非满队列误报过载。

producer 只有在 consumer 声明进入 `Wait` 后才发送 channel 唤醒信号。消费者
活跃时，Publish 热路径只执行一次 atomic waiting 检查，不产生逐消息 channel
调度。

关闭和故障采用单向 drain：

- `Close` 设置 closed 并唤醒 consumer。
- Stage 1 继续 drain 已经 enqueue 的请求后才关闭 ordered queue。
- Stage 2 完成 WAL 和 market dispatch 后才关闭 market queue。
- 若 Stage 1/2 失败，剩余 ingress slot 逐个以失败结果完成，不遗留等待中的
  `Submit`。

## 3. 对象复用

v3 复用了以下热路径对象：

- `[]submitRequest`：每个 Stage 1 batch 从 pool 获取，Stage 2 完成后归还在
  market dispatch 之后。
- `chan submitResponse`：由 sequencer 内部 pool 管理，调用方收到结果后归还。
- `encodeBuf`：Stage 2 将整个 batch 的命令连续编码到同一块 byte slice。
- `payloads`：指向 `encodeBuf` 子切片的索引切片，WAL append 返回后重置。

market apply 队列保存 `submitRequest` 的副本，而不是指向可复用 batch slot 的
指针。这是必要的所有权边界：Stage 2 dispatch 完成后可以回收 batch，而 market
worker 仍能安全地完成调用方。

## 4. WAL 双水位

`MaxBatch` 仍是单次 WAL append 的 record 软上限。新增 `MaxBatchBytes` 控制
命令编码后的字节软上限：

| Option | Default | 说明 |
| --- | ---: | --- |
| `MaxBatch` | 4,096 | 单次 WAL append 的最大记录数 |
| `MaxBatchBytes` | 131,072 | 单次 WAL append 的软字节水位 |
| `CollectBatch` | 4,096 | Stage 1 单次最多收集条数 |
| `CommitDelay` | 1 ms | Stage 2 等待更多 order batch 的时间上限 |

Stage 2 在一个 batch 完成后检查字节水位。单个 Stage 1 batch 已经超过水位时，
允许该 batch 单独提交；这与“软上限”定义一致，不会为了拆分而增加额外的
pipeline 等待。WAL 仍由唯一 flusher 写入，并在已有 segment 内使用 Linux
`fdatasync`。

## 5. 不变量

1. Stage 1 仍是唯一分配 `AcceptedAt` 的 goroutine。
2. Ring 的 consumer 只有一个，按预留顺序推进 `dequeue`。
3. WAL 顺序等于 Stage 1 ordered batch 顺序。
4. 只有 WAL `sync` 成功的命令才会进入 market queue。
5. 同一 market 仍由唯一 worker 按 WAL index 顺序 apply。
6. `MaxInFlight` 或 Ring 满载都会在定序前快速失败。
7. 定序后的请求即使调用方取消，也必须完成 durable 和 apply 流程。
8. market worker 不得持有已回收 batch slot 的指针。
9. `DequeuePending` 不得转换为 `ErrOverloaded` 或“队列为空”。

## 6. 与 v2 的剩余边界

RingBuffer 降低的是入口交接和临时对象的 CPU/GC 成本，不会消除
`fdatasync` 的物理延迟。当前实现仍保留：

- 每请求至少一个 response channel；通过 pool 复用，但同步 API 仍需要唤醒。
- 每个 batch 的 WAL CRC 和独立 record header。
- one-shot benchmark 中的入口 goroutine 栈扫描。

因此生产部署仍必须在 Gateway 连接、用户和交易对层限流，不能把
`MaxInFlight` 当作完整流量治理。

## 7. 验证要求

修改 sequencer、command codec 或 ring 后至少执行：

```bash
go vet ./...
go test -race ./...
go test -run '^$' -bench 'BenchmarkSequencer|BenchmarkTryEnqueueTryDequeue' -benchmem ./internal/sequencer ./internal/ringbuffer/mpsc
```

压测日志需要记录 throughput、P50/P99/P99.9、overload rejection、WAL
batch/record/bytes、heap、GC、RSS 和 CPU profile。具体结果见
`docs/testing/2026-12-02-sequencer-v3-ringbuffer/`。
