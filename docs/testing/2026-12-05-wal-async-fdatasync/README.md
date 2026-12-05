# WAL 异步 fdatasync 测试记录

日期：2026-12-05

父提交：`8ee6c69 perf(wal): parallelize shard batch encoding`

分支：`feat/disk-journaling-perf`

## 结论

- 已删除同步 `Log.AppendBatch(payloads)` 语义，直接替换为：

```go
future, err := log.AppendBatch(ctx, wal.Batch{Payloads: payloads})
indexes, err := future.Wait(ctx)
```

- `async` 模式每个 WAL 使用一个长期 writer goroutine、有界 MPSC ring 和 durable
  future。没有为每个 batch 创建 goroutine。
- future 只在覆盖该 batch 的 `fdatasync` 成功后完成；future 完成前不得 apply 或
  ACK 客户端。
- `Close` 会停止新提交、排空已接受 batch、完成全部 future、执行最终 sync，再关闭
  文件和目录锁。
- journaling/throughput journaling 使用 async 与双批次 pipeline：
  `journaling` 原始吞吐提升 `47.1%-91.1%`，`throughput-journaling` 提升
  `21.0%-68.4%`。
- offered-rate latency 使用同一 Future API 的 inline durable 模式。async 在该低队列
  深度场景增加了 writer park/wake 长尾，inline 将 smoke p99 从约 `91-244ms` 拉回
  `3.2ms`。
- 三族 full journaling 共 16/16 场景通过，无命令错误、交叉盘口、panic 或 OOM。

## 核心实现

代码位置：

- `source/backend-final/internal/persistence/wal/async.go`
- `source/backend-final/internal/persistence/wal/wal.go`
- `source/backend-final/internal/persistence/command/command.go`
- `benchmark/exchangecore/executor.go`

### API 与所有权

```go
type Batch struct {
    Payloads [][]byte
    Release  func(error)
}

type AppendFuture struct {
    done    chan struct{}
    indexes []uint64
    err     error
    release func(error)
}
```

- `AppendBatch` 成功后 payload 所有权转移到 WAL。
- 调用方在 future 完成前不得修改 payload。
- `Release` 恰好调用一次，command journal 用它回收到编码 slab pool。
- `Future.Wait(ctx)` 的取消只停止等待，不撤销已经接受的 WAL batch。

### Writer 生命周期

```text
Producer
  -> bounded MPSC ring
  -> single WAL writer goroutine
  -> write frames
  -> fdatasync
  -> complete futures
  -> caller applies and ACKs
```

异步配置：

| 配置 | 默认值 |
|---|---:|
| Write queue size | 64 batches |
| Max writer records/batch | 16,384 |
| Max writer payload bytes/batch | 16 MiB |
| Benchmark in-flight group depth | 2 |

队列满时阻塞背压或返回调用方 context 错误，不丢 WAL 记录。

### 顺序与线性化

- submission linearization point：MPSC slot reservation/publication。
- index assignment：writer 按队列入队顺序分配。
- durability point：覆盖 batch 的 `fdatasync` 成功。
- successful response：目标 orderbook apply 完成之后。
- `LastIndex` 只暴露已经 sync 的索引；writer 写盘过程中持有 WAL metadata lock。
- `Porcupine` 新增 WAL append future 历史校验，操作区间从提交开始到 future 返回，
  并校验并发 append 的索引可被线性化为 `1..N`。

### Close 与错误

- `Close` 先关闭 submission gate，再等待所有已经被接受的 batch。
- async writer 处理 close barrier 后执行最终 sync 并释放文件锁。
- write/sync 错误是终止性错误：当前 batch、队列中 batch 和后续提交全部失败。
- inline 模式使用同一 Future API，但在调用 goroutine 内完成 write/fdatasync；
  它不启动 writer goroutine，用于 latency QoS。

## 测试配置

配置来源：

`docs/testing/2026-12-04-perfbench-journaling-config/README.md`

| 项目 | 配置 |
|---|---|
| Scale | `full` |
| GOMAXPROCS | `4` |
| GOGC | `100` |
| Seed | `23` |
| `journaling` iterations | `1` |
| `throughput-journaling` iterations | `1` |
| `latency-journaling` warmup / rates | `1` / `1` |
| WAL segment | `256 MiB` |

执行命令：

```sh
cd benchmark

go build -o bin/perfbench-async-v6 ./cmd/perfbench

./bin/perfbench-async-v6 -family journaling -scale full \
  -iterations 1 -gomaxprocs 4 \
  -out ../docs/testing/2026-12-05-wal-async-fdatasync/results/full

./bin/perfbench-async-v6 -family throughput-journaling -scale full \
  -iterations 1 -gomaxprocs 4 \
  -out ../docs/testing/2026-12-05-wal-async-fdatasync/results/full

./bin/perfbench-async-v6 -family latency-journaling -scale full \
  -warmup-cycles 1 -max-latency-rates 1 -gomaxprocs 4 \
  -out ../docs/testing/2026-12-05-wal-async-fdatasync/results/full-inline-latency
```

## Journaling

与 2026-12-04 shard 编码版本对比：

| 场景 | previous M/s | async M/s | 变化 | previous write | async write |
|---|---:|---:|---:|---:|---:|
| `journaling_margin` | 0.262670 | 0.397699 | +51.41% | 11.42s | 7.54s |
| `journaling_exchange` | 0.256369 | 0.408900 | +59.50% | 11.70s | 7.34s |
| `journaling_multi_symbol_small` | 0.239866 | 0.378822 | +57.93% | 12.51s | 7.92s |
| `journaling_multi_symbol_medium` | 0.191470 | 0.365875 | +91.09% | 15.67s | 8.20s |
| `journaling_multi_symbol_large` | 0.251885 | 0.370539 | +47.11% | 11.91s | 8.10s |
| `journaling_multi_symbol_huge` | 0.142416 | 0.226693 | +59.18% | 70.22s | 44.11s |

完整 family wall time 为 `24:34.44`，CPU `78%`，最大 RSS `30,265,200 KiB`。

## Throughput Journaling

| 场景 | previous M/s | async M/s | 变化 |
|---|---:|---:|---:|
| `throughput_journaling_margin` | 0.210962 | 0.355308 | +68.42% |
| `throughput_journaling_exchange` | 0.236768 | 0.336605 | +42.17% |
| `throughput_journaling_multi_symbol_medium` | 0.271106 | 0.422340 | +55.78% |
| `throughput_journaling_multi_symbol_large` | 0.289837 | 0.350797 | +21.03% |
| `throughput_journaling_multi_symbol_huge` | 0.190616 | 0.270527 | +41.92% |

完整 family wall time 为 `3:43.55`，CPU `240%`，最大 RSS `24,389,172 KiB`。

## Latency Journaling

async 模式首先用于 latency family，但 smoke 和 full 都出现明显长尾。原因是每个
offered-rate group 完成后 producer 立即等待 future，队列深度很低，独立 writer
goroutine 的 park/wake 和 P 调度延迟成为关键路径。

同一 smoke 场景：

| 模式 | p50 | p99 | worst |
|---|---:|---:|---:|
| previous inline-like path | 1.615ms | 3.333ms | 7.754ms |
| async writer | 1.703-1.740ms | 90.9-244.3ms | 100.6-294.8ms |
| final inline future | 1.712ms | 3.227ms | 9.361ms |

因此最终选择：

```text
FamilyJournaling           -> WriteModeAsync
FamilyThroughputJournaling -> WriteModeAsync
FamilyLatencyJournaling    -> WriteModeInline
```

inline 仍使用 Future、严格 durable 语义和相同错误传播，只是不把 `fdatasync` 调度到
另一个 goroutine。

full inline 结果：

| 场景 | achieved/s | p50 | p99 | p99.99 |
|---|---:|---:|---:|---:|
| `latency_journaling_margin` | 109,549 | 6,129.975ms | 12,327.059ms | 12,385.780ms |
| `latency_journaling_exchange` | 104,714 | 5,773.459ms | 13,073.646ms | 13,652.460ms |
| `latency_journaling_multi_symbol_medium` | 183,848 | 931.398ms | 2,100.822ms | 2,257.584ms |
| `latency_journaling_multi_symbol_large` | 157,705 | 2,221.933ms | 4,084.204ms | 4,197.450ms |
| `latency_journaling_multi_symbol_huge` | 174,845 | 2,156.921ms | 6,851.396ms | 7,400.849ms |

full inline 仍受本轮持续压测后的存储状态影响，部分场景比上一日记录慢；smoke
back-to-back 结果用于确认 async 调度长尾已被消除。

## CPU 与内存 Profile

async full medium profile：

| 指标 | 结果 |
|---|---:|
| Original throughput | `0.450696 M/s` |
| WAL write duration | `6.656s` |
| Replay throughput | `0.212541 M/s` |
| Total CPU samples | `59.11s` |
| Max RSS | `2,401,320 KiB` |
| GC count after | `16` |
| GC pause after | `10,661,735ns` |

CPU 热点：

- Linux syscall `7.24s`，仍以 `fdatasync` 为主。
- `wal.commitWriteGroup` cumulative `2.75s`。
- `wal.appendRecord` cumulative `1.68s`。
- orderbook map 与 cancel/place 仍是主要 CPU 消耗。

heap alloc profile：

- `prepareBatch`：约 `709 MiB`
- `compileCommand`：约 `591 MiB`
- WAL `appendRecord`：约 `583 MiB`
- command shard encoding：约 `231 MiB`

profile：

- `profiles/async-medium-cpu.pprof`
- `profiles/async-medium-cpu-top.txt`
- `profiles/async-medium-cpu-focus.txt`
- `profiles/async-medium-heap.pprof`
- `profiles/async-medium-heap-alloc-top.txt`
- `profiles/async-medium-heap-inuse-top.txt`

## 内存、GC 与压力

| Full family | wall | CPU | max RSS |
|---|---:|---:|---:|
| journaling async | 24:34.44 | 78% | 30,265,200 KiB |
| throughput-journaling async | 3:43.55 | 240% | 24,389,172 KiB |
| latency-journaling inline | 9:15.53 | 209% | 37,250,484 KiB |

- `journaling_multi_symbol_huge` GC 增加 18 次，pause 增加 `5,381,419ns`。
- `throughput_journaling_multi_symbol_huge` GC 增加 10 次，pause 增加
  `1,697,076ns`。
- `latency_journaling_multi_symbol_huge` GC 增加 15 次，pause 增加
  `3,113,172ns`。
- 最大 Go `sys` 出现在 inline latency huge：`41,173,098,496 bytes`，约
  `38.35 GiB`。
- huge 后 `heap_idle_ratio` 约 `0.99995-0.99997`，表示 Go runtime 保留空闲 span，
  不等同于 OS 外部碎片率。
- 所有 full 场景 swaps 为 0，没有 OOM。

逐场景数据见 `memory-gc-results.tsv`。

## 正确性与测试

| 测试 | 结果 | wall | max RSS | 日志 |
|---|---|---:|---:|---|
| backend `go test -count=1 -v ./...` | PASS | 8.76s | 226,916 KiB | `logs/backend-unit-tests.log` |
| backend `go test -race -count=1 -v ./...` | PASS | 1:06.03 | 246,376 KiB | `logs/backend-race-tests.log` |
| benchmark `go test -count=1 -v ./...` | PASS | 0.89s | 90,524 KiB | `logs/benchmark-unit-tests.log` |
| benchmark `go test -race -count=1 -v ./...` | PASS | 3.81s | 102,020 KiB | `logs/benchmark-race-tests.log` |
| backend `go vet ./...` | PASS | 0.75s | 44,828 KiB | `logs/backend-go-vet.log` |
| benchmark `go vet ./...` | PASS | 0.72s | 94,656 KiB | `logs/benchmark-go-vet.log` |

新增 WAL 生命周期测试覆盖：

- future 在 sync 返回前不完成；
- release callback 恰好执行一次；
- Close 排空已接受 future；
- sync 失败完成当前和 queued future；
- 有界队列 context backpressure；
- inline 模式成功与失败；
- WAL concurrent append future Porcupine history。

## 性能回退与崩溃记录

- 第一版 latency 预取实现存在空队列 busy-loop，导致 smoke 卡死；中断记录为
  `logs/async-v2-latency-smoke-resource.log`。已撤回该预取实现。
- async latency 在低队列深度下 p99 达 `90-244ms`，确认是调度长尾；最终切换
  inline durable。
- replay 吞吐没有随写吞吐同步提升，部分场景 replay ratio 下降，说明恢复端
  多 market 重建索引是下一阶段瓶颈。
- async pipeline 增加短生命周期 prepared batch 和 future，medium profile RSS
  约 `2.29 GiB`；仍显著低于 huge 场景的容量边界。
- `prepareBatch` 是当前最大 Go 分配点，下一轮可使用可回收 prepared batch pool。

## 文件索引

- `results/full/`：journaling 与 throughput-journaling 15 个 JSON
- `results/full-inline-latency/`：latency-journaling 5 个 JSON
- `results/profile-medium/`：CPU/heap profile 对应结果
- `comparison-journaling.tsv`
- `comparison-throughput-journaling.tsv`
- `comparison-latency-inline.tsv`
- `comparison-latency-async-regression.tsv`
- `journaling-results.tsv`
- `throughput-journaling-results.tsv`
- `latency-journaling-inline-results.tsv`
- `memory-gc-results.tsv`
- `logs/`：canonical test、perfbench、`/usr/bin/time -v` 与资源日志
- `profiles/`：CPU/heap profile 及 top/focus
