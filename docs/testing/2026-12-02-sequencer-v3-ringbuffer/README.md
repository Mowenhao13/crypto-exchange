# Sequencer v3 RingBuffer Test - 2026-12-02

## 1. 结论

先确认历史状态：v2 pipeline 已在 `c970082` 提交，并由 `4be89e5` 合并进
`main`；当前 `main` 源码不是未提交的实现。本工作树记录的是 v2 之后的 v3
入口 RingBuffer 和对象复用改造。

本次在 v2 pipeline 之上完成 `improve.md` 剩余的入口和分配优化，并补齐 MPSC
边界与线性一致性处理：

- 新增有界 MPSC ingress RingBuffer，替换 `Submit` 到 Stage 1 的 channel handoff。
- 将消费结果区分为 `DequeueReady`、`DequeueEmpty`、`DequeuePending`，禁止把
  producer 已预留但尚未发布的 slot 当成空队列。
- `TryEnqueue` 仅在容量真正耗尽时返回 false；其他并发 slot 状态变化在 producer
  内重试，避免非满队列误报 `ErrOverloaded`。
- consumer 等待采用状态注册和二次检查，producer 只在 consumer 等待时发送唤醒
  信号。
- 修复容量 1、容量取整溢出、预留 slot 不可跳过等边界。
- batch slice、response channel、命令编码 buffer 和 payload 索引均复用。
- WAL commit batch 同时受 record 数和编码字节水位约束。
- market apply 使用请求副本，避免 Stage 2 回收 batch 后留下悬空响应 channel。
- 新增 ring wrap、MPSC、对象释放和 Porcupine linearizability 测试。

关键结果：

1. 10,000 请求、`MaxInFlight=12000`、ingress capacity 16,384 时三次运行均无
   overload；throughput 范围 **25,032-85,864 req/s**，P99 范围
   **116.3-399.4 ms**。虚拟机调度和 `fdatasync` 抖动仍然很大。
2. 50,000 one-shot 请求在 `MaxInFlight=12000` 下完成 13,009、拒绝 36,991；
   completed throughput **51,439 req/s**，总完成速率 **197,705 req/s**，
   accepted P99 **252.8 ms**，reject P99 **92.0 ms**。
3. Sequencer benchmark 三次均值 **229,640 ns/op、2 allocs/op**；直接 MPSC
   enqueue/dequeue 均值 **47.73 ns/op、0 allocs/op**。
4. 全量 `go test -race ./...` 通过。剩余首要成本仍是 WAL `fdatasync`、
   one-shot goroutine 栈扫描和同步等待，而不是 ring slot 分配本身。

## 2. 环境

| Item | Value |
| --- | --- |
| CPU | QEMU Virtual CPU version 2.5+ |
| Logical CPUs | 32 |
| GOMAXPROCS | 32 |
| Memory | 62 GiB |
| Go | go1.26.11 linux/amd64 |
| WAL directory | 每次运行使用独立临时目录 |

环境详情见 `environment.log`。

## 3. 正确性

| Check | Result | Log |
| --- | --- | --- |
| Build | PASS | `build.log` |
| Go Vet | PASS | `go-vet.log` |
| `go test ./...` | PASS | `all-tests.log` |
| `go test -race ./...` | PASS | `race-tests.log` |
| MPSC FIFO/wrap tests | PASS | `race-tests.log` |
| Ring linearizability test | PASS | `race-tests.log` |
| Ring/sequencer repeat count | PASS | `repeat-tests.log` |
| MPSC 25 轮 Race 压力 | PASS | `mpsc-race-stress.log` |
| Porcupine history | PASS | `porcupine.log` |
| Sequencer close drain test | PASS | `race-tests.log` |
| WAL byte watermark test | PASS | `race-tests.log` |
| Command append-encode reuse test | PASS | `race-tests.log` |

## 4. Benchmark

`benchmarks.log` 的关键结果：

| Benchmark | 3-run mean |
| --- | ---: |
| `BenchmarkSequencerSubmit-32` | 229,639.67 ns/op, 2 allocs/op |
| `BenchmarkTryEnqueueTryDequeue-32` | 47.73 ns/op, 0 B/op, 0 allocs/op |

多生产者端到端 Benchmark 使用容量 1,024，每轮由对应数量的 producer 并发写入、
单 consumer 持续读取：

| Producers | 3-run mean |
| ---: | ---: |
| 1 | 121.67 ns/op |
| 2 | 222.53 ns/op |
| 4 | 482.17 ns/op |
| 8 | 680.40 ns/op |
| 16 | 743.07 ns/op |

`BenchmarkSequencerSubmit` 每轮执行 place + cancel；因此 229,640 ns/op 是
两次 durable submit 的成本，不应直接当成单请求延迟。多生产者成本上升来自共享
`enqueue` 游标 CAS 和 QEMU 调度竞争，不是 slot 分配；每档仍保持 0 allocs/op。

## 5. 负载测试

无 profiling 的 10,000 请求三次运行：

| Metric | Value |
| --- | ---: |
| Completed | 10,000 |
| Rejected overload | 0 |
| Throughput range | 25,032-85,864 req/s |
| P99 range | 116.3-399.4 ms |
| WAL batches / records | 3-4 / 10,000 |
| Max observed batch | 5,071-5,599 records |
| Max observed batch bytes | 319,473-352,737 |
| GC count / pause total | 3 / 2.263-2.404 ms |
| Allocation | 2,498-2,685 B/request |
| Max RSS | 74,896-76,176 KiB |
| Fragmentation proxy | 16.220-17.521% |

`MaxInFlight=12000` 的 50,000 请求运行：

| Metric | Value |
| --- | ---: |
| Completed | 13,009 |
| Rejected overload | 36,991 |
| Completed throughput | 51,439 req/s |
| Total completion throughput | 197,705/s |
| Accepted P99 | 252.8 ms |
| Reject P99 | 92.0 ms |
| Max RSS | 186,512 KiB |
| GC count / pause total | 4 / 1.344 ms |

完整原始输出：

- `raw/sequencer-10k-final.log`
- `raw/sequencer-50k-final.log`
- `raw/sequencer-10k-runs.log`
- `raw/sequencer-10k.log`（带 CPU/profile 的诊断运行）
- `raw/sequencer-10k-gctrace.log`

负载存在明显的虚拟机调度和文件系统同步抖动。最终 10k 三次运行的 completed
throughput 为 25.0k 到 85.9k req/s；因此单次结果不能作为 SLA，README 报告范围
并保留全部原始日志。

## 6. CPU 与 GC

带 profile 的 10k 诊断运行见 `profiles/sequencer-10k-cpu-top.txt` 和
`profiles/sequencer-10k-mem-alloc-top.txt`、`profiles/sequencer-10k-mem-inuse-top.txt`。
主要 CPU 符号：

- `runtime.(*lfstack).pop`: 18.39%
- `runtime.futex`: 10.34%
- `runtime.getempty`: 20.69% cumulative
- `runtime.markroot`: 33.33% cumulative
- `Command.validate`: 16.09% cumulative

这仍然是 one-shot goroutine 栈、调度和同步等待的成本；RingBuffer 降低的是
入口 slot 和 batch slice 的分配，不改变测试进程创建 10k/50k goroutine 的事实。
MPSC 的 16,384 slot 预分配约 2.1 MiB，是固定容量成本。内存 profile 的主要分配
仍来自 goroutine/运行器、batch pool 和 WAL record buffer，而不是每请求 channel。

## 7. 后续工作

1. 用固定 producer 数的 closed-loop benchmark 与 one-shot goroutine benchmark
   分开，避免 goroutine 栈扫描掩盖 sequencer 稳态成本。
2. 继续评估 response completion ring 或 caller-owned completion slot，但必须先
   解决同步 API 的结果发布所有权。
3. 在 Gateway/UDS 之前做连接、用户和交易对限流，避免 50k goroutine 同时进入
   测试进程。
4. 对 WAL segment 预分配、`fdatasync` 和设备队列深度做独立实验。
5. 做小时级 RSS、heap class、GC pause 和 fragmentation 长稳测试。
6. 若生产 producer 长期超过 8 个，评估 producer 本地批量预留或分片入口，
   以降低共享 enqueue 游标 CAS 竞争。
