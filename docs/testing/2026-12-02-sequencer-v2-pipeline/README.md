# Sequencer v2 Pipeline Test - 2026-12-02

## 1. 结论

v2 已按 `docs/architecture/engine/sequencer/sequencer-v2.md` 实现并验证：

- 单定序 goroutine 只负责校验、分配 `AcceptedAt` 和有界排队。
- 专职 WAL goroutine 合并多个定序批次后连续写入并同步。
- Market Worker 在 durable + apply 后直接完成调用方。
- `MaxInFlight=10000` 阻止无界请求堆积，超载返回 `ErrOverloaded`。
- Gateway 将超载映射为 HTTP 429。
- Linux WAL 数据提交使用 `fdatasync`，目录发布和轮转仍使用完整 `fsync`。

关键结果：

1. 未超过准入上限的 1 万请求，三次 completed throughput 为
   **9.72 万、11.61 万、10.47 万 req/s**，P99 为
   **103 ms、86 ms、95 ms**。
2. 默认准入下，50 万请求接受约 1.00 万，拒绝约 49.00 万；
   accepted P99 从 v1 的 **13.36 s** 降到 **约 0.545 s**。
3. 关闭准入进行全量接收对照，50 万请求 throughput 从 v1 的
   **3.72 万** 提升到 **12.73 万 req/s**，P99 从 **13.36 s**
   降到 **3.92 s**，约提升 3.4 倍。
4. 没有达到 `improve.md` 中“5 到 10 倍”的假设。剩余瓶颈是：
   WAL `fdatasync`、数十万 goroutine 的栈/调度、响应 channel 和 GC。

## 2. 测试环境

| Item | Value |
| --- | --- |
| CPU | QEMU Virtual CPU version 2.5+ |
| Logical CPUs | 32 |
| GOMAXPROCS | 32 |
| Memory | 62 GiB |
| Go | go1.26.11 linux/amd64 |
| Kernel | Linux 7.0.0-28-generic |
| Workload | 一次性同步启动的 one-shot goroutine |

完整环境见 `environment.log`。

## 3. 基准负载

默认参数：

```text
MaxBatch=4096
CollectBatch=4096
MaxDelay=1ms
CommitDelay=1ms
QueueDepth=64
MaxInFlight=10000
```

每个 Sequencer 请求包含：

- ingress validation 和 admission。
- `requests` channel。
- 定序、时间戳和 ordered batch queue。
- WAL 合并、编码、连续 write、`fdatasync`。
- market apply。
- caller response channel。

裸 channel 基线使用与新 Sequencer request channel 相同的 `MaxBatch*2`
容量，只测 Go channel handoff 和 goroutine 调度。

## 4. 准入内吞吐

1 万请求低于 `MaxInFlight`，没有超载拒绝：

| Run | Throughput | P50 | P99 | WAL batches | Max batch |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 97,234 req/s | 93.327 ms | 102.721 ms | 5 | 3,923 |
| 2 | 116,086 req/s | 76.434 ms | 86.055 ms | 3 | 4,790 |
| 3 | 104,709 req/s | 86.387 ms | 95.337 ms | 7 | 3,749 |

方差主要来自虚拟机调度、一次性启动 1 万 goroutine 和文件系统同步抖动。
这组数据不能用单次最好结果代表生产 SLA。

## 5. 超载与准入

| Goroutines | Completed | Rejected | Completed req/s | Accepted P99 | Reject P99 | Total completions/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 50,000 | 10,017 | 39,983 | 102,616 | 97.504 ms | 76.280 ms | 512,211 |
| 100,000 | 10,018 | 89,982 | 37,862 | 264.417 ms | 240.802 ms | 377,944 |
| 200,000 | 10,949 | 189,051 | 27,365 | 399.982 ms | 352.370 ms | 499,871 |
| 500,000 | 10,002 | 489,998 | 18,352 | 544.836 ms | 374.367 ms | 917,411 |

说明：

- `MaxInFlight` 限制同时未完成请求，`RequestQueueDepth` 限制 ingress queue。
  两者任一满载都会返回 `ErrOverloaded`。
- reject latency 包含启动和调度数十万 goroutine 的成本，不是纯 CAS 拒绝耗时。
- 500k 行 Total completions 高，是因为绝大多数请求走快速拒绝，并不代表
  50 万笔业务订单都完成了撮合。

与 v1 对比：

| Case | v1 Throughput | v1 P99 | v2 Throughput | v2 P99 |
| --- | ---: | ---: | ---: | ---: |
| 默认准入，500k | 37,213 req/s | 13.363 s | 1.84 万 accepted req/s | 0.545 s |
| 关闭准入，500k | 37,213 req/s | 13.363 s | 127,268 req/s | 3.924 s |

默认准入的 v2 accepted throughput 较低，是因为 50 万 goroutine 仍在竞争 CPU
执行 admission/reject；核心保护目标是把 P99 从秒级队列崩溃拉回亚秒级。

## 6. 全量接收对照

为单独观察流水线，将 `MaxInFlight` 和 `RequestQueueDepth` 都提升到请求总数：

| Requests | v1 Throughput | v1 P99 | v2 Throughput | v2 P99 | v2 Max RSS |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 200,000 | 36,797 req/s | 5.407 s | 100,544 req/s | 1.987 s | 1,181 MiB |
| 500,000 | 37,213 req/s | 13.363 s | 127,268 req/s | 3.924 s | 2,526 MiB |

全量接收的 500k v2 RSS 与 v1 的约 2.54 GiB 基本持平。直接编码 WAL frame
和精确复制 request batch 抵消了流水线额外结构的大部分内存成本。

## 7. GC

10 万 goroutine、默认准入：

| Mode | Completed throughput | Accepted P99 | GC count | GC pause total | CPU cores |
| --- | ---: | ---: | ---: | ---: | ---: |
| natural | 37,862 req/s | 264.417 ms | 4 | 7.203 ms | 17.454 |
| forced 10 ms | 17,044 req/s | 477.136 ms | 10 | 23.758 ms | 22.148 |

- 每 10 ms 强制 GC 使 completed throughput 下降约 55.0%。
- P99 增加约 80.4%。
- 主要成本仍是扫描 10 万以上 goroutine 栈和 runtime mark assist。
- v2 的 admission 限制了核心队列，但不能阻止测试进程创建的所有入口 goroutine
  被 GC 扫描。生产网关必须在 goroutine 创建前限流。

`GODEBUG=gctrace=1` 见 `raw/sequencer-100k-gctrace.log`。

## 8. 内存与碎片

默认准入 500k：

- 最大 RSS：`1,466,404 KiB`，约 `1.40 GiB`。
- 每请求累计分配：约 `852 B`。
- GC 后 heap 约 `239 MiB`，主要是订单簿中的有效订单。
- heap fragmentation proxy 约 `6.99%`。
- major page faults delta 为 0，swap 为 0，无 OOM。

全量接收 500k：

- 最大 RSS：约 `2.47 GiB`。
- GC pause total：`35.885 ms`。
- 最大单次 pause：`33.355 ms`。

短时 fragmentation proxy 没有持续增长趋势，但这不能替代数小时长稳测试。

## 9. Benchmark 与 Profile

Sequencer benchmark 每轮执行一次 place + cancel：

```text
238.625 us/op   1250 B/op   8 allocs/op
236.703 us/op   1254 B/op   8 allocs/op
333.426 us/op   1256 B/op   8 allocs/op
```

v1 记录为约 `533-720 us/op`、`2360 B/op`、`17 allocs/op`。v2 约提升一倍，
分配字节下降约 47%，malloc 次数下降超过 50%。

WAL `AppendBatch` 大 batch：

| Batch | Latency | Alloc/op | Allocs/op |
| ---: | ---: | ---: | ---: |
| 1 | 0.82-1.33 ms | 8 B | 1 |
| 64 | 2.39-9.21 ms | 553-595 B | 1 |
| 4,096 | 4.06-12.95 ms | 39.8-40.5 KB | 2 |

优化前 batch-4096 为约 `532 KB/op`、`4099 allocs/op`。将 frame 直接编码进
WAL 复用缓冲后，稳态分配下降约 92%。

CPU profile：

| Symbol | Flat | Cumulative |
| --- | ---: | ---: |
| Linux syscall | 29.37% | 29.37% |
| `runtime.futex` | 13.49% | 13.49% |
| `Journal.AppendBatch` | 0% | 34.92% |
| `wal.syncData` | 0% | 21.43% |
| `Sequencer.Submit` | 0.79% | 11.90% |

结论：WAL 持久化仍是首要成本，其次是 goroutine/channel 调度。RingBuffer
可以继续优化内存和调度，但无法单独消除 `fdatasync` 上限。

产物：

- `profiles/sequencer-bench-cpu.pprof`
- `profiles/sequencer-bench-mem.pprof`
- `profiles/sequencer-cpu-top.txt`
- `profiles/sequencer-mem-alloc-top.txt`
- `profiles/sequencer-mem-inuse-top.txt`

## 10. 正确性

| Check | Result | Log |
| --- | --- | --- |
| Build | PASS | `build.log` |
| Go Vet | PASS | `go-vet.log` |
| `go test -race ./...` | PASS | `race-tests.log` |
| Harness Sequencer race | PASS | `harness-sequencer-race.log` |
| Harness channel race | PASS | `harness-channel-race.log` |
| Admission overload test | PASS | `race-tests.log` |
| Caller cancellation after sequencing | PASS | `race-tests.log` |
| HTTP 429 mapping | PASS | `race-tests.log` |
| WAL segment/rotation/replay tests | PASS | `race-tests.log` |

## 11. 后续工作

1. 用固定 producer 数的 closed-loop benchmark 单独测 WAL 稳态吞吐，降低
   one-shot goroutine 调度噪声。
2. 在 Gateway/UDS 之前限流，避免测试进程本身创建几十万 goroutine。
3. 评估 MPSC RingBuffer，但必须保留 FIFO、close drain、失败处理、slot reuse
   和 Porcupine history 检查。
4. 评估 group commit 的 bytes/records 双水位，以及 WAL segment 预分配。
5. 对长稳 RSS、heap class、GC pause 和磁盘延迟做小时级测试。

