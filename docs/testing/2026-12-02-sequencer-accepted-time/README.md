# Sequencer Accepted Time Test Record

日期：2026-12-02
分支：`feat/limit-market-order-design`
基线提交：`0064aa8`

## 1. 修复目标

价格时间优先中的“时间”定义为订单被唯一 sequencer 接受的顺序，而不是 Gateway
墙钟时间或客户端提供的 timestamp。

修复前：

- Gateway 在提交 sequencer 前写入 `time.Now()`。
- UDS 命令的时间由外部生产者提供。
- 并发请求完成资金预留和进入 channel 的顺序，可能与 Gateway timestamp 顺序相反。
- FIFO 实际仍按 sequencer 应用顺序执行，但订单展示时间可能与该顺序矛盾。

修复后：

- Gateway 和 UDS ingress 可以提交时间戳为 0 的命令。
- 唯一 sequencer 在 WAL append 前分配权威接受时间。
- 同一 sequencer 生命周期内时间严格递增，即使注入时钟相同或回拨也会使用
  `lastAcceptedTimestamp + 1`。
- 该时间写入 WAL，并被订单快照、trade 和 order state 事件共同使用。
- FIFO 的最终依据仍是 WAL/sequencer 顺序，不直接比较 timestamp。

## 2. 验证结果

| 检查 | 结果 | 日志 |
| --- | --- | --- |
| Build | PASS | `build.log` |
| Go Vet | PASS | `go-vet.log` |
| 聚焦测试 | PASS | `focused-tests.log` |
| Gateway/WAL 时间一致性 | PASS | `gateway-timestamp-tests.log` |
| 全量测试 | PASS | `all-tests.log` |
| Race Detector | PASS | `race-tests.log` |
| Sequencer benchmark | PASS | `benchmark.log` |

关键测试：

- `TestIngressCommandMayDeferTimestampAssignment`
- `TestSequencerAssignsMonotonicAuthoritativeTimestamps`
- `TestExchangeUsesSequencerAssignedTimestampInWAL`
- UDS ingress 零 timestamp 命令测试

`TestSequencerAssignsMonotonicAuthoritativeTimestamps` 验证：

1. 第一笔订单客户端 timestamp 为 9999，第二笔为 0。
2. sequencer 时钟依次返回 2000 和 1500。
3. 实际写入订单的时间为 2000 和 2001。
4. 同价订单仍按 sequencer 接受顺序排列为订单 1、订单 2。
5. WAL 重放后 FIFO 和时间完全一致。

## 3. Sequencer Benchmark

命令：

```sh
GOMAXPROCS=8 go test ./internal/sequencer \
  -run '^$' \
  -bench '^BenchmarkSequencerSubmit$' \
  -benchmem \
  -benchtime=500ms \
  -count=3
```

结果：

```text
719.872 us/op   2361 B/op   17 allocs/op
532.950 us/op   2361 B/op   17 allocs/op
537.314 us/op   2360 B/op   17 allocs/op
```

该 benchmark 每个 operation 包含一次 place 和一次 cancel，因此包含两次完整
sequencer 提交、WAL 写入和 market apply。

## 4. CPU Profile

命令：

```sh
GODEBUG=gctrace=1 /usr/bin/time -v go test ./internal/sequencer \
  -run '^$' \
  -bench '^BenchmarkSequencerSubmit$' \
  -benchmem \
  -benchtime=2s \
  -cpuprofile sequencer-cpu.pprof \
  -memprofile sequencer-mem.pprof
```

主要结果：

- `231.252 us/op`
- `2404 B/op`
- `14 allocs/op`
- CPU profile 总采样 1.09s

CPU 热点：

| 符号 | Flat | Cumulative | 分析 |
| --- | --- | --- | --- |
| `linux.Syscall6` | 36.70% | 36.70% | WAL write/sync 系统调用 |
| `wal.writeFull` | 0.92% | 33.94% | 持久化写路径 |
| `Sequencer.Submit` | 0.92% | 11.01% | channel 提交与等待 |
| `runtime.selectgo` | 4.59% | 10.09% | channel/timer select |
| `Orderbook.PlaceLimitOrder` | 0.92% | 4.59% | 内存撮合 |

sequencer benchmark 的主要瓶颈是 WAL I/O，而不是新增时间分配逻辑。

## 5. Memory 与 GC

profile 同次运行：

- Maximum RSS：116,760 KiB
- Major page faults：6
- Minor page faults：34,536
- Swaps：0
- GC 后 heap 稳定在约 1-4 MiB
- 无崩溃、OOM 或 swap

主要 allocation：

| 路径 | alloc_space |
| --- | --- |
| `Sequencer.collect` | 16.05 MiB |
| `Sequencer.commit` | 15.56 MiB |
| `Market.begin` | 7.50 MiB |
| `Sequencer.Submit` | 6.00 MiB |
| WAL record / command encode | 7.50 MiB |

分配主要来自批量收集、请求/响应 channel 和 WAL payload 构造。新增的接受时间分配
只包含一次 `int64` 生成与写码，不构成独立热点。

## 6. 产物

- `focused-tests.log`
- `gateway-timestamp-tests.log`
- `all-tests.log`
- `race-tests.log`
- `benchmark.log`
- `profile-run.log`
- `profiles/sequencer-cpu.pprof`
- `profiles/sequencer-mem.pprof`
- `profiles/sequencer-cpu-top.txt`
- `profiles/sequencer-mem-top.txt`
- `profiles/sequencer-mem-inuse-top.txt`
