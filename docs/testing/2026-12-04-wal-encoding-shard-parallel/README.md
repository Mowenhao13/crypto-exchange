# WAL 编码 Shard 并行测试记录

日期：2026-12-04

父提交：`bd4d4b3 perf(benchmark): pool perfbench limit orders by symbol`

分支：`feat/disk-journaling-perf`

## 结论

- 实现保持原 WAL 二进制格式、全局索引顺序和单写者所有权不变。
- 每个 matching worker 内可将命令批次切成最多 4 个连续编码 shard。每个 shard 写入
  独立连续缓冲区，完成后仍按原输入顺序调用 `Log.AppendBatch`。
- 4,096 条命令编码基准中，传统逐命令分配从约 `606.6 us/op`、`4,097 allocs/op`
  降到 4 shard 的 `221.0 us/op`、`9 allocs/op`，耗时下降约 `63.6%`，分配次数下降
  约 `99.8%`。
- 同一 full medium CPU profile 中，命令编码累计 CPU 从约 `4.02s` 降到 `3.63s`，
  下降约 `9.7%`。
- 三族 full journaling 测试共 16/16 场景通过，所有 replay/hash 校验通过，无命令
  错误、交叉盘口、panic 或 OOM。
- 端到端收益在单 worker 与 huge 场景上较明显；medium/small 出现波动和回退，主要
  由 `fdatasync`、replay 和系统页缓存波动放大，不能归因于编码 CPU 路径本身。

## 实现

代码位置：

- `source/backend-final/internal/persistence/command/command.go`
- `source/backend-final/internal/persistence/command/command_test.go`
- `benchmark/exchangecore/executor.go`
- `benchmark/exchangecore/executor_test.go`

核心变化：

1. 新增 `Journal.AppendBatchWithOptions` 和 `BatchOptions.EncodeShards`。
2. 批次按连续区间划分；各 shard 只写自己的 `payloads[start:end]`，不会并发改写相同
   元素。
3. 每条 payload 指向所属 shard 的连续 slab；WAL 在 `AppendBatch` 返回前完成同步
   copy，因此 slab 可以在返回后回收到 `sync.Pool`。
4. 每个进程池最多保留 4 MiB slab，避免 huge 场景长期持有过大的单批缓存。
5. 命令不足 32 条、只请求一个 shard 或单 worker 无并行预算时走无 goroutine 的
   串行 slab 路径。
6. benchmark 默认编码并行预算为：

```text
encode_shards_per_worker = clamp(GOMAXPROCS / matching_workers, 1, 4)
```

因此 `GOMAXPROCS=4` 时：

| Matching workers | Encode shards/worker | 总编码并发预算 |
|---:|---:|---:|
| 1 | 4 | 4 |
| 2 | 2 | 4 |
| 4 | 1 | 4 |
| 8 | 1 | 8 个 matching worker 已提供并行度 |

### 顺序与线性化

- 编码 shard 的完成顺序不影响 WAL 顺序，payload 由原始 index 放回 `payloads[index]`。
- WAL 顺序仍由 `Log.AppendBatch` 的互斥锁、连续 frame 写入和最终 `fdatasync` 确定。
- 本次没有新增共享数据面队列，也没有改变 submission completion；日志在 sync 完成前
  仍不可见。
- 新增测试覆盖并行编码后的 WAL replay 顺序、内容和校验失败时不推进 WAL index。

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
| `latency-journaling` warmup | `1` |
| `latency-journaling` measured rates | `1`，起始 `200,000/s` |
| WAL segment | `256 MiB` |

执行命令：

```sh
cd benchmark

go build -o bin/perfbench-optimized-v2 ./cmd/perfbench

./bin/perfbench-optimized-v2 \
  -family journaling \
  -scale full \
  -iterations 1 \
  -gomaxprocs 4 \
  -out ../docs/testing/2026-12-04-wal-encoding-shard-parallel/results

./bin/perfbench-optimized-v2 \
  -family throughput-journaling \
  -scale full \
  -iterations 1 \
  -gomaxprocs 4 \
  -out ../docs/testing/2026-12-04-wal-encoding-shard-parallel/results

./bin/perfbench-optimized-v2 \
  -family latency-journaling \
  -scale full \
  -warmup-cycles 1 \
  -max-latency-rates 1 \
  -gomaxprocs 4 \
  -out ../docs/testing/2026-12-04-wal-encoding-shard-parallel/results
```

## 编码微基准

命令：4,096，3 次 `1s` benchmark 的中位数。

| 实现 | ns/op | B/op | allocs/op | 相对 legacy 耗时 |
|---|---:|---:|---:|---:|
| legacy 逐命令分配 | 606,579 | 425,988 | 4,097 | - |
| slab, 1 shard | 326,972 | 100,091 | 5 | -46.1% |
| slab, 2 shards | 245,808 | 101,189 | 7 | -59.5% |
| slab, 4 shards | 221,035 | 100,586 | 9 | -63.6% |
| slab, 8 shards | 220,658 | 100,118 | 13 | -63.6% |

4 shard 后继续增加到 8 shard 没有明显 CPU 收益，因此默认上限设为 4。

日志与 profile：

- `encoding-benchmark.log`
- `profiles/encoding-shards-4-heap.pprof`
- `profiles/encoding-shards-4-heap-alloc-top.txt`

## Journaling

旧值为 `docs/testing/2026-12-03-exchange-core-full-matrix` 的同机记录。

| 场景 | old original M/s | new original M/s | 变化 | old replay M/s | new replay M/s |
|---|---:|---:|---:|---:|---:|
| `journaling_margin` | 0.216672 | 0.262670 | +21.23% | 0.430633 | 0.476610 |
| `journaling_exchange` | 0.247549 | 0.256369 | +3.56% | 0.433629 | 0.476756 |
| `journaling_multi_symbol_small` | 0.259523 | 0.239866 | -7.57% | 0.287265 | 0.308424 |
| `journaling_multi_symbol_medium` | 0.286894 | 0.191470 | -33.26% | 0.197476 | 0.217137 |
| `journaling_multi_symbol_large` | 0.219403 | 0.251885 | +14.80% | 0.154242 | 0.170250 |
| `journaling_multi_symbol_huge` | 0.122627 | 0.142416 | +16.14% | 0.078594 | 0.082189 |

完整 family wall time 为 `25:25.90`，CPU `80%`，最大 RSS `35,672,944 KiB`。

## Throughput Journaling

| 场景 | old median M/s | new median M/s | 变化 |
|---|---:|---:|---:|
| `throughput_journaling_margin` | 0.220789 | 0.210962 | -4.45% |
| `throughput_journaling_exchange` | 0.227474 | 0.236768 | +4.09% |
| `throughput_journaling_multi_symbol_medium` | 0.333892 | 0.271106 | -18.80% |
| `throughput_journaling_multi_symbol_large` | 0.282167 | 0.289837 | +2.72% |
| `throughput_journaling_multi_symbol_huge` | 0.159854 | 0.190616 | +19.24% |

完整 family wall time 为 `4:12.36`，CPU `226%`，最大 RSS `28,994,460 KiB`。

## Latency Journaling

延迟均按计划发送时间到批次完成时间计算。

| 场景 | achieved/s 变化 | p50 变化 | p99 变化 |
|---|---:|---:|---:|
| `latency_journaling_margin` | +9.13% | -35.59% | -18.81% |
| `latency_journaling_exchange` | -7.43% | -7.26% | +19.34% |
| `latency_journaling_multi_symbol_medium` | +11.79% | -35.30% | -48.59% |
| `latency_journaling_multi_symbol_large` | +5.66% | -51.58% | -44.75% |
| `latency_journaling_multi_symbol_huge` | +7.07% | -16.21% | -27.04% |

主要绝对值：

| 场景 | achieved/s | p50 | p99 | p99.99 |
|---|---:|---:|---:|---:|
| `latency_journaling_margin` | 111,939 | 5,077.205 ms | 11,513.364 ms | 11,798.577 ms |
| `latency_journaling_exchange` | 109,412 | 5,089.788 ms | 12,318.671 ms | 12,419.334 ms |
| `latency_journaling_multi_symbol_medium` | 192,513 | 282.460 ms | 1,265.107 ms | 1,396.179 ms |
| `latency_journaling_multi_symbol_large` | 197,179 | 338.035 ms | 988.021 ms | 1,062.994 ms |
| `latency_journaling_multi_symbol_huge` | 170,028 | 2,970.616 ms | 9,030.337 ms | 9,265.218 ms |

完整 family wall time 为 `9:23.49`，CPU `221%`，最大 RSS `34,753,080 KiB`。

## CPU Profile

对 `journaling_multi_symbol_medium` 在优化前后分别运行 full 单轮和 CPU profile。
profile 有采样与 I/O 扰动，因此只比较相对热点，不把其 M/s 作为 canonical 结果。

同一 focus 范围：

| 路径 | baseline cumulative | optimized cumulative | 变化 |
|---|---:|---:|---:|
| `Journal` 命令编码 | 4.02s | 3.63s | -9.7% |
| `wal.Log.AppendBatch` | 2.65s | 2.94s | +10.9% |
| `bookExecutor.executeBatch` | 27.81s | 27.62s | -0.7% |
| Linux syscall | 6.36s | 6.50s | +2.2% |

编码 CPU 降低后，剩余主热点仍是：

- `Syscall6` / `fdatasync`
- orderbook map 操作
- `CancelOrderByIDAt` / `cancelLocked`
- `PlaceLimitOrder`
- WAL frame CRC 和连续写缓冲

profile 文件：

- `profiles/baseline-medium-cpu.pprof`
- `profiles/baseline-medium-cpu-top.txt`
- `profiles/baseline-medium-cpu-focus.txt`
- `profiles/optimized-medium-cpu.pprof`
- `profiles/optimized-medium-cpu-top.txt`
- `profiles/optimized-medium-cpu-focus.txt`

## 内存、GC 与压力指标

完整 family 资源摘要：

| Family | wall | CPU | max RSS | 日志 |
|---|---:|---:|---:|---|
| journaling | 25:25.90 | 80% | 35,672,944 KiB | `perf-journaling-resource.log` |
| throughput-journaling | 4:12.36 | 226% | 28,994,460 KiB | `perf-throughput-journaling-resource.log` |
| latency-journaling | 9:23.49 | 221% | 34,753,080 KiB | `perf-latency-journaling-resource.log` |

- 最大 Go `sys` 出现在 `latency_journaling_multi_symbol_huge`:
  `40,836,632,040 bytes`，约 `38.03 GiB`。
- `journaling_multi_symbol_huge` 的 GC 次数增加 18，GC pause 增加
  `4,869,769 ns`。
- huge 场景后 `heap_idle_ratio` 达 `0.99997`，这是 Go runtime 保留空闲 span 的
  代理值，不等同于 OS RSS 或外部内存碎片率。
- 当前索引规模仍为 100,000 symbols、约 4 个 symbol shards；本优化没有增加订单索引
  数量，只增加短暂存在的编码 slab。池化上限为每进程每 shard 4 MiB。
- 全部场景无 swap、无 OOM。huge 压测时最大 RSS 接近 34 GiB，仍是后续容量测试的
  主要内存边界。

完整逐场景 GC 数据见 `memory-gc-results.tsv`。

## 测试验证

| 测试 | 结果 | wall | max RSS | 日志 |
|---|---|---:|---:|---|
| backend `go test -count=1 -v ./...` | PASS | 20.86s | 227,656 KiB | `backend-unit-tests.log` |
| backend `go test -race -count=1 -v ./...` | PASS | 1:08.99 | 256,708 KiB | `backend-race-tests.log` |
| benchmark `go test -count=1 -v ./...` | PASS | 0.92s | 92,832 KiB | `benchmark-unit-tests.log` |
| benchmark `go test -race -count=1 -v ./...` | PASS | 3.48s | 97,592 KiB | `benchmark-race-tests.log` |
| backend `go vet ./...` | PASS | 1.28s | 42,380 KiB | `backend-go-vet.log` |
| benchmark `go vet ./...` | PASS | 0.54s | 23,580 KiB | `benchmark-go-vet.log` |

三族 perfbench 共 16 个场景全部满足：

- `validation.passed=true`
- `command_errors=0`
- `crossed_books=0`
- snapshot + WAL replay state hash 一致

## 性能回退与原因

第一版实现让每个 matching worker 都固定使用 4 个编码 shard。在 4 个 matching
worker、`GOMAXPROCS=4` 时形成 16 路编码 goroutine，端到端 medium 写阶段由
`10.10s` 上升到 `10.99s`。该结果保存在 `optimized-v1-regression/`。

随后将总编码并行度限制到 scheduler 预算：

```text
GOMAXPROCS / matching_workers
```

medium/small 仍存在端到端 M/s 下降。同一 full medium 场景多次观测为：

| 运行 | original M/s | write duration | 说明 |
|---|---:|---:|---|
| baseline | 0.297129 | 10.10s | 单场景，带 CPU profile |
| optimizer v1 | 0.273071 | 10.99s | 16 路编码过订阅 |
| optimizer v2 | 0.223729 | 13.41s | 单场景，带 CPU profile |
| final family | 0.191470 | 未单独输出汇总 | 六场景连续运行，I/O 波动 |

该组数据说明 medium 的 wall throughput 对 `fdatasync` 和存储状态高度敏感。CPU
profile 同时显示编码路径 CPU 确实下降，因此不能把 medium 回退描述成编码并行无效。
后续应优先推进 WAL 双缓冲、I/O 与 CPU pipeline 重叠，以及独立压测盘/页缓存隔离。

## 文件索引

- `results/`：三族 16 个场景完整 JSON
- `journaling-results.tsv`
- `throughput-journaling-results.tsv`
- `latency-journaling-results.tsv`
- `memory-gc-results.tsv`
- `comparison-journaling.tsv`
- `comparison-throughput-journaling.tsv`
- `comparison-latency-journaling.tsv`
- `perf-*.log`：perfbench canonical 输出
- `perf-*-resource.log`：`/usr/bin/time -v` 的 CPU、RSS、page fault、context switch
- `profiles/`：CPU、heap 和 top/focus 文本
- `baseline/`：同机 medium baseline
- `optimized-v1-regression/`：过订阅编码的回归记录
- `optimized-v2/`：调度预算收敛后的 medium profile 记录
