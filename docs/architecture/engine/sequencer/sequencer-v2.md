# Sequencer v2: Bounded Pipelined Ordering

状态：已实现

日期：2026-12-02

上游讨论：`improve.md`

## 1. 目标

Sequencer v2 解决当前串行屏障的三个问题：

1. 定序 goroutine 在 WAL `write + sync` 期间停止收集新请求。
2. WAL 提交后，定序 goroutine 等待所有 market apply 完成才处理下一批。
3. 无限请求 goroutine 可以全部堆在入口，形成数十秒的排队尾延迟。

v2 保留现有 `Submit` 的完成语义：

> 返回成功时，命令已经持久化到 WAL，且目标 market 已完成撮合。

这样可以继续支持 Gateway 在返回后读取订单状态和成交结果，不需要把同步 API
改成“仅持久化”的异步 API。

## 2. 不变量

以下不变量优先于吞吐目标：

1. 只有一个 Stage 1 定序 goroutine 分配 `AcceptedAt`。
2. `AcceptedAt` 和命令进入有序队列的顺序一致且严格递增。
3. WAL 由唯一 Stage 2 goroutine 写入，记录顺序等于 Stage 1 顺序。
4. 命令只有在 WAL batch 成功 `sync` 后才能投递到 market。
5. 同一 market 的 apply 顺序严格等于该 market 的 WAL index 顺序。
6. 不同 market 可以并行 apply。
7. 每个 market 的 `LastIndex` 必须推进到该 market 已观察到的全局 WAL index，
   即使该 batch 没有该 market 的命令。
8. `Submit` 成功返回前，目标 market 的状态变化和 trade result 已可见。
9. 进入定序阶段后，命令不可撤销，`Submit` 等待最终持久化和撮合结果。
10. 超过 `MaxInFlight` 或 ingress queue 容量的请求在定序前快速失败，不进入
    WAL 或订单簿。

## 3. 流水线

```text
Submit callers
     |
     v
[Admission CAS: MaxInFlight]
     |
     v
[Stage 1: ordering goroutine]
  - ingress validation
  - authoritative timestamp
  - collect batch
  - enqueue immutable ordered batch
     |
     v
[ordered batch queue: bounded]
     |
     v
[Stage 2: WAL flusher goroutine]
  - coalesce several ordered batches
  - encode commands
  - one contiguous batch write
  - one data sync
  - route durable commands by market
  - enqueue advance barriers
     |
     +----------------------+----------------------+
     v                      v                      v
[Market A worker]      [Market B worker]      [Market N worker]
  - FIFO apply            - FIFO apply            - FIFO apply
  - update orderbook      - update orderbook      - update orderbook
  - complete caller       - complete caller       - complete caller
```

Stage 1 不接触磁盘。Stage 2 不等待 market result。Market Worker 在 apply 完成后
直接向调用方 response channel 发送结果。

## 4. 完成与线性一致性

### 4.1 定序点

v2 将“命令被 Stage 1 接收并分配 `AcceptedAt`”定义为 sequencer admission point。
从该点开始，命令必须进入 WAL，不能因为调用方离开而撤销。

失败边界：

- admission 前取消：返回 `context.Canceled`，命令不会执行。
- admission 后、定序前取消：命令不会执行，返回 `context.Canceled`。
- 定序后取消：取消不再中断 `Submit`，命令完成并返回最终结果。
- WAL 失败：所有受影响请求返回 WAL 错误，未持久化命令不得 apply。
- market apply 失败：该 market 的 WAL index 仍已消费，返回确定性撮合错误。

### 4.2 撮合线性化点

单市场状态机的线性化顺序仍然是 WAL index 顺序。`AcceptedAt` 用于业务时间和事件
时间，不替代 WAL index 作为 FIFO 排序依据。

Porcupine 模型应只观察：

- 成功 place/cancel 的 WAL order。
- 确定性拒绝对应一个已经消费的 WAL index。
- 成功 `Submit` 返回后，其状态变化已经可观察。

v2 不宣称“资金预留 + WAL + 撮合 + 清算”是单个跨服务线性一致事务。

## 5. 批处理与参数

默认参数：

| Option | Default | 说明 |
| --- | ---: | --- |
| `CollectBatch` | 4,096 | Stage 1 单次最多收集条数 |
| `MaxDelay` | 1 ms | 低负载下 Stage 1 最长等待 |
| `CommitDelay` | 1 ms | Stage 2 等待其他 order batch 合并 |
| `MaxBatch` | 4,096 | 单次 WAL append 的软上限 |
| `RequestQueueDepth` | `MaxBatch*2` | Stage 1 ingress channel 容量 |
| `QueueDepth` | 64 | Stage 1 到 Stage 2 的有界 batch 数 |
| `MaxInFlight` | 10,000 | 已准入、尚未完成的请求上限 |

两个 batch 参数分工不同：

- `CollectBatch` 控制定序阶段的调度粒度。
- `MaxBatch` 允许 WAL 在磁盘 I/O 期间合并多个定序批次。

高负载时 WAL 合并批次，低负载时 `MaxDelay` 和 `CommitDelay` 保证延迟有上限。
不建议只把 `MaxBatch` 调到很大，因为出站 batch 仍受上游到达速率和延迟阈值约束。

## 6. Admission Control

`Submit` 先通过原子 CAS 获取 in-flight 名额，再尝试非阻塞写入容量为
`RequestQueueDepth` 的 ingress channel。任一有界资源耗尽都返回
`sequencer.ErrOverloaded`，Gateway 映射为 HTTP 429。

准入发生的时机早于 request channel 阻塞，因此大量入口 goroutine 不会全部进入
sequencer 等待队列。`MaxInFlight` 不是吞吐目标，而是保护 P99 的熔断阈值。

生产网关还应在连接、用户和交易对上分层限流。Sequencer 的 admission control 是
最后一道核心保护，不是完整流量治理方案。

## 7. WAL 批量写与同步

当前 WAL 每条记录仍保留独立 32-byte header、CRC 和 index，但 `AppendBatch`
会把一个连续 segment 内的全部 frame 放入复用写缓冲，减少为少量 `Write` 调用。

Linux 上 WAL 数据追加使用 `fdatasync`：

- 数据 append 和 segment 内数据提交使用 `fdatasync`。
- segment 创建、目录发布、轮转、截断和 repair 仍使用完整 `fsync`。
- 非 Linux 平台回退到 `File.Sync`。

这个区分依赖“固定 WAL 文件的已存在 segment 内追加，记录自描述且 CRC 校验”这一
格式约束。如果未来改变为稀疏文件、文件长度预分配或依赖 mtime 的保留策略，必须
重新审计 metadata durability。

## 8. Market 与快照

每个 market 仍是 single-writer。WAL batch 投递完本批命令后，会向所有 market
投递一个只推进 `LastIndex` 的 barrier：

```text
market apply queue:
[cmd index=101] [cmd index=105] [advance index=110]
```

barrier 与命令在同一条 FIFO 队列中执行，因此 market 无命令时也能安全地把全局
WAL index 推进到 110。

Snapshot Manager 继续使用 market gate：

- Worker 在 gate 内 apply command 和更新 `LastIndex`。
- Snapshot 在 gate 内读取一致的 book 和 index。
- 序列化在 gate 外执行。

## 9. 关闭顺序

关闭采用单向 drain：

1. `Close` 拒绝新提交，并把 close marker 放到 request channel 尾部。
2. Stage 1 drain 当前 batch，然后关闭 ordered queue。
3. Stage 2 drain 所有 ordered batch，完成 WAL 和 market dispatch。
4. Stage 2 关闭 market apply queue，等待各 market drain。
5. 关闭 command journal。
6. 关闭 sequencer done。

任何阶段不得在仍有已定序命令时直接丢弃 market apply queue。

## 10. 为什么暂不替换为 RingBuffer

> v3 已在 v2 后补上 MPSC ingress RingBuffer、对象复用和 WAL 字节水位，见
> `sequencer-v3.md`。本节保留 v2 当时的决策记录。

上一轮 profiler 显示，在 10 万 one-shot goroutine 压测中：

- `runtime.lfstack` 和 GC stack scan 是重要热点。
- 请求 allocation 同时来自 request/response channel、goroutine stack 和 batch slice。
- 单纯替换 `chan` 不能消除每请求 goroutine、完成等待和 WAL fsync。

v2 先引入：

- 有界 admission。
- 更少的一次跨 goroutine 等待。
- WAL batch 合并。
- 连续写缓冲。

只有在固定 producer 数量、关闭 admission overload 的 benchmark 中证明 channel
仍占主导 CPU 后，才进入强类型 MPSC RingBuffer 实现。RingBuffer 必须提供：

- 多生产者安全发布协议。
- 单消费者顺序 drain。
- slot 可复用且不会让旧请求长时间 pin 住大对象。
- close 和 failed 状态下的确定性 drain。
- race、FIFO、wrap-around 和 Porcupine 历史验证。

## 11. 验证要求

每次修改 Sequencer 或 WAL batch 路径至少执行：

```bash
go vet ./...
go test -race ./...
go test -run '^$' -bench 'BenchmarkSequencer|BenchmarkWALAppendBatch' -benchmem ./internal/sequencer ./internal/persistence/wal
```

压测必须同时记录：

- completed throughput。
- overload rejection latency。
- accepted P50/P99/P99.9/max。
- WAL batch count、records 和 observed max batch。
- GC count、pause、heap、RSS 和 fragmentation proxy。
- CPU profile。

具体结果见 `docs/testing/2026-12-02-sequencer-v2-pipeline/`。

