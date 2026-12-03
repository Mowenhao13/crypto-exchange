# Exchange-Core 44 场景 Full Matrix 测试记录

日期：2026-12-03

代码版本：

- `main`：`4477718d1551b71a449575c709ddab1eccf9ca13`
- group commit 修复：`3ee3e71 perf(benchmark): group commit journaled latency batches`
- benchmark 功能分支：`feat/benchmark-integration`

测试目录：
`/home/halllo-max/projects/crypto-exchange/docs/testing/2026-12-03-exchange-core-full-matrix`

## 结论

- 44/44 个 `external/exchange-core` 对应 full 场景通过。
- 44 个结果均为 `validation.passed=true`，`command_errors=0`，`crossed_books=0`。
- 矩阵累计 183,000,000 条 benchmark commands、243,078,000 条 prefill orders。
- 44 个场景结果时长之和为 `4,856,151,537,858 ns`，即 `80m56.152s`；该值是各场景
  `Result.Duration` 之和，不是一次进程 wall time。
- 最长场景为 `journaling_multi_symbol_huge`，结果时长
  `1,246,611,579,870 ns`，即 `20m46.612s`。
- 最大进程 RSS 出现在 `latency_journaling_multi_symbol_huge` 所属 full family run：
  `35,266,160 KiB`，约 `33.63 GiB`。
- 全程没有 OOM、panic、命令错误和交叉盘口；换页空间在 huge 阶段接近耗尽，是当前
  运行环境的主要内存风险。

## 运行环境

| 项目 | 配置 |
|---|---|
| OS | Ubuntu, Linux `7.0.0-28-generic` |
| CPU | 32 vCPU, `QEMU Virtual CPU version 2.5+` |
| RAM | 62 GiB |
| Swap | 4 GiB；huge 压测时接近 100% 使用 |
| 文件系统 | 250 GiB，测试结束时约 109 GiB 可用 |
| Go | `go1.26.11 linux/amd64` |
| 调度 | `GOMAXPROCS=4` |
| GC | `GOGC=100` |
| 单一 benchmark seed | `23` |

机器同时运行 MySQL、Kafka、ClickHouse 等常驻服务，因此 CPU、内存和 IO 存在外部
干扰。环境快照见 `environment.log`。

## 执行口径

- 所有场景使用 `-scale full`，保留标准 symbol/user/account/prefill/command 规模。
- 44 个场景均使用 `iterations=1`，以控制完整矩阵 wall time；场景 JSON 仍保留
  exchange-core 原始的 10/25/32/50 次重复配置。
- `latency` 与 `latency-journaling` 统一使用 `warmup-cycles=1`、
  `max-latency-rates=1`，正式档从 `200K/s` 起步。场景定义仍保留原始 warmup 数和
  多档 rate 扫描配置。
- `throughput-journaling` 和 `orderbook-throughput` 使用 `iterations=1`。
- latency journaling 的命令按 `MessagesInGroupLimit` 聚合，每次 group 一次
  `AppendBatch/fsync`，再统一应用；延迟从计划发送时间计算到整组完成。

## 测试验证

| 测试 | 结果 | wall time | 最大 RSS | 日志 |
|---|---|---:|---:|---|
| benchmark `go test -count=1 -v ./...` | PASS | 2.68s | 94,856 KiB | `logs/benchmark-unit-tests.log` |
| backend `go test -count=1 -v ./...` | PASS | 9.36s | 228,692 KiB | `logs/backend-unit-tests.log` |
| benchmark `go test -race -count=1 -v ./...` | PASS | 4.84s | 97,332 KiB | `logs/benchmark-race-tests.log` |
| backend `go test -race -count=1 -v ./...` | PASS | 1m06.19s | 242,124 KiB | `logs/backend-race-tests.log` |
| benchmark `go vet ./...` | PASS | 1.94s | 100,916 KiB | `logs/benchmark-go-vet.log` |
| backend `go vet ./...` | PASS | 2.65s | 115,452 KiB | `logs/backend-go-vet.log` |

## Throughput

| 场景 | M commands/s | GC during timed run |
|---|---:|---:|
| `throughput_peak` | 0.866014 | 25 |
| `throughput_multi_symbol_medium` | 0.600330 | 34 |
| `throughput_margin` | 0.517499 | 7 |
| `throughput_exchange` | 0.510849 | 16 |
| `throughput_multi_symbol_large` | 0.480560 | 43 |
| `throughput_multi_symbol_huge` | 0.323422 | 53 |

非 journaling throughput 范围为 `0.323422-0.866014 M/s`。huge 场景包含 100,000
symbols、30M prefill 和 10M commands，是纯内存路径中最低吞吐。

## Offered-Rate Latency

延迟单位均为 ms；每档目标速率为 `200,000/s`。

| 场景 | achieved/s | p50 | p99 | p99.99 | worst |
|---|---:|---:|---:|---:|---:|
| `latency_margin` | 199,999.855 | 0.053 | 0.245 | 5.057 | 5.513 |
| `latency_exchange` | 199,999.006 | 0.054 | 0.248 | 10.326 | 10.483 |
| `latency_multi_symbol_medium` | 199,999.167 | 0.055 | 1.632 | 8.442 | 9.810 |
| `latency_multi_symbol_large` | 199,999.174 | 0.066 | 101.810 | 180.814 | 182.375 |
| `latency_multi_symbol_huge` | 199,998.957 | 0.075 | 0.342 | 1.791 | 3.553 |

`latency_multi_symbol_large` 的 p99 明显高于 huge，说明 50,000-symbol、4-worker
配置存在调度/索引抖动，而不是单纯随 symbol 数量单调恶化。

## Latency Journaling

| 场景 | achieved/s | p50 | p99 | p99.99 | worst |
|---|---:|---:|---:|---:|---:|
| `latency_journaling_multi_symbol_medium` | 172,203.097 | 436.601 | 2,461.008 | 2,702.180 | 2,706.341 |
| `latency_journaling_multi_symbol_large` | 186,616.683 | 698.089 | 1,788.346 | 1,936.196 | 1,937.704 |
| `latency_journaling_multi_symbol_huge` | 158,797.335 | 3,545.235 | 12,377.391 | 12,972.982 | 12,977.344 |
| `latency_journaling_exchange` | 118,195.073 | 5,488.247 | 10,322.182 | 10,380.902 | 10,382.528 |
| `latency_journaling_margin` | 102,569.839 | 7,883.194 | 14,180.942 | 14,248.051 | 14,249.138 |

group commit 已避免“每条命令一次 fsync”，但在 `200K/s` offered rate 下仍无法达到
目标。margin/exchange 单 worker 场景完成速率仅约 `102.6K/s`、`118.2K/s`，p50 已
达到数秒，说明 WAL batch encode、write/sync 和 batch 完成等待仍是主导瓶颈。

## One-Command Latency

单位为 us。

| 场景 | commands | p50 | p99 | p99.99 | worst |
|---|---:|---:|---:|---:|---:|
| `latency_commands_margin` | 3,000,000 | 3.903 | 23.048 | 87.392 | 1,417.377 |
| `latency_commands_exchange` | 3,000,000 | 3.931 | 23.016 | 87.392 | 1,211.021 |
| `latency_commands_multi_symbol_medium` | 3,000,000 | 12.676 | 65.328 | 239.040 | 3,074.514 |
| `latency_commands_multi_symbol_large` | 3,000,000 | 14.124 | 38.320 | 101.280 | 825.817 |
| `latency_commands_multi_symbol_huge` | 10,000,000 | 18.520 | 76.448 | 276.352 | 6,619.210 |

Avalanche IOC：

| 场景 | commands | p50 | p99 | p99.99 | worst |
|---|---:|---:|---:|---:|---:|
| `avalanche_margin` | 3,000,000 | 2.321 | 19.336 | 92.896 | 1,405.382 |
| `avalanche_exchange` | 3,000,000 | 2.331 | 19.048 | 91.488 | 1,370.216 |
| `avalanche_multi_symbol_medium` | 3,000,000 | 3.511 | 38.704 | 132.672 | 2,062.505 |
| `avalanche_multi_symbol_large` | 3,000,000 | 3.941 | 72.992 | 147.008 | 612.663 |

全部 operation 分位数在 `command-latency-by-operation.tsv`，9 个场景共 900 条
top-slow 样本在 `command-latency-top-slow.tsv`。

## Hiccup

| 指标 | 结果 |
|---|---:|
| offered rate | 500,000/s |
| threshold | 200,000 ns |
| commands | 3,000,000 |
| hiccups over threshold | 2,999,991 |
| p50 completion latency | 981.205 ms |
| p99 completion latency | 2,280.653 ms |
| worst hiccup | 2,303.230 ms |

该场景几乎每条命令都超过 `200us`。它不是 Go GC hiccup，而是单 worker 在
`500K/s` offered rate 下严重饱和，排队延迟持续累积。128 个记录样本见
`hiccup-samples.tsv`。

## Persistence

| 场景 | snapshot bytes | write | load | restore | original M/s | restored M/s | ratio |
|---|---:|---:|---:|---:|---:|---:|---:|
| `persistence_margin` | 85,520 | 6.563ms | 3.028ms | 0.885ms | 0.400712 | 0.367694 | 0.918 |
| `persistence_exchange` | 85,520 | 4.260ms | 1.515ms | 0.666ms | 0.415979 | 0.506313 | 1.217 |
| `persistence_multi_symbol_medium` | 87,717,011 | 35.660s | 18.882s | 1.261s | 0.530843 | 0.550933 | 1.038 |
| `persistence_multi_symbol_large` | 267,232,485 | 173.287s | 63.411s | 4.203s | 0.392121 | 0.467754 | 1.193 |
| `persistence_multi_symbol_huge` | 2,566,629,523 | 374.407s | 201.860s | 49.687s | 0.223592 | 0.330990 | 1.480 |

快照总字节数 `2,921,750,059`。huge snapshot 写盘和读取是本矩阵最长路径的一部分。

## Journaling

| 场景 | WAL bytes | write | replay | original M/s | replay M/s | ratio |
|---|---:|---:|---:|---:|---:|---:|
| `journaling_margin` | 486,262,900 | 13.846s | 6.966s | 0.216672 | 0.430633 | 1.987 |
| `journaling_exchange` | 486,262,900 | 12.119s | 6.918s | 0.247549 | 0.433629 | 1.752 |
| `journaling_multi_symbol_small` | 502,197,559 | 11.560s | 10.443s | 0.259523 | 0.287265 | 1.107 |
| `journaling_multi_symbol_medium` | 616,728,817 | 10.457s | 15.192s | 0.286894 | 0.197476 | 0.688 |
| `journaling_multi_symbol_large` | 854,696,176 | 13.673s | 19.450s | 0.219403 | 0.154242 | 0.703 |
| `journaling_multi_symbol_huge` | 5,174,643,379 | 81.548s | 127.236s | 0.122627 | 0.078594 | 0.641 |

WAL 总字节数 `8,120,791,731`。huge replay ratio 为 `0.641`，恢复吞吐低于原始写入，
说明 WAL replay 与多 market 重建索引是主要恢复成本。

## Throughput Journaling

| 场景 | M commands/s |
|---|---:|
| `throughput_journaling_multi_symbol_medium` | 0.333892 |
| `throughput_journaling_multi_symbol_large` | 0.282167 |
| `throughput_journaling_exchange` | 0.227474 |
| `throughput_journaling_margin` | 0.220789 |
| `throughput_journaling_multi_symbol_huge` | 0.159854 |

## OrderBook Direct

| 场景 | commands | M commands/s |
|---|---:|---:|
| `orderbook_direct_1k` | 3,000,000 | 0.475833 |
| `orderbook_direct_1m` | 5,000,000 | 0.328712 |

## CPU、RSS 和系统指标

以下 `/usr/bin/time -v` 覆盖本次续跑的 12 个场景：

| Family run | wall time | CPU | max RSS | major faults | voluntary switches | 日志 |
|---|---:|---:|---:|---:|---:|---|
| latency-journaling | 10m38.49s | 209% | 35,266,160 KiB | 2 | 3,036,645 | `logs/latency-journaling-full.log` |
| throughput-journaling | 4m20.38s | 248% | 28,639,436 KiB | 1 | 407,328 | `logs/throughput-journaling-full.log` |
| orderbook-throughput | 27.79s | 110% | 1,473,168 KiB | 0 | 43,136 | `logs/orderbook-throughput-full.log` |

前 32 个场景的进程级 `/usr/bin/time` footer 不在 staging log 中；其逐场景 Go runtime
内存、GC 次数、GC pause、heap idle/inuse 和 CPU fraction 均保存在 raw JSON，并已
展开到 `full-matrix-metrics.tsv`。

## 内存和 GC

- 最大 Go runtime `sys` 出现在 journaling huge 的后置运行态：
  `38,192,130,536 bytes`，约 `35.57 GiB`。
- journaling huge 的 GC 次数从 424 增至 442，增加 18 次；
  `pause_total_ns` 增加 `248,787,018 ns`，约 `248.8 ms`。
- persistence huge 的 GC 次数增加 16，pause 增加 `4,374,697 ns`。
- huge journaling latency 的进程 RSS 最高到 `33.63 GiB`，压测期间 swap 只剩数 MiB。
- `heap_idle_ratio_after` 在部分 journaling 场景达到约 `0.984`，表示 Go runtime
  保留了大量 idle spans，不等同于 OS 级内存碎片率；该列作为碎片/保留内存代理指标。
- `heap_fragmentation_proxy_after` 定义为
  `(heap_inuse - heap_alloc) / heap_inuse`，同样只是 runtime heap 代理值。

## 索引负担代理指标

- 最大索引范围代理值为 `100,000 symbols * 300 expected depth = 30,000,000`，
  使用 4 个 single-writer symbol shards。
- huge 场景 benchmark 前约 `11.65M-14.18M` heap objects。
- 当前结果没有单独暴露每个 active order index 的最终基数，因此报告不把它伪称为
  实际索引条目数；`index_scope_depth_x_symbols`、`index_shards`、
  `memory_before_heap_objects` 和 workload 分布用于横向比较索引负担。

## CPU / Alloc Profile

为 group commit 后的 latency journaling 单独运行了 full `latency_journaling_margin`
profile。profile 运行本身有采样开销，因此其 `117,279/s`、p50 `5.396s` 不作为
canonical 性能结果，只用于热点分析。

CPU profile：

- `profiles/latency-journaling-margin-cpu.pprof`
- `profiles/latency-journaling-margin-cpu-top.txt`
- `profiles/latency-journaling-margin-cpu-focus.txt`

主要路径：

| 路径 | 指标 |
|---|---:|
| `bookExecutor.executeBatch` | 71.29% cumulative |
| `engineWorker.run` | 79.06% cumulative |
| `wal.Log.AppendBatch` | 18.52% cumulative |
| `Journal.AppendBatch` | 23.70% cumulative |
| `bookExecutor.applyPrimitive` | 28.78% cumulative |
| map `matchH2` | 10.78% flat |
| Linux syscall | 9.61% flat |
| Orderbook `cancelLocked` | 7.22% cumulative |

Heap profile：

- `profiles/latency-journaling-margin-heap.pprof`
- `profiles/latency-journaling-margin-heap-alloc-top.txt`
- `profiles/latency-journaling-margin-heap-inuse-top.txt`

profile 生命周期累计分配约 `5.05 GB`，主要分配路径：

| 路径 | alloc_space |
|---|---:|
| `bookExecutor.executeBatch` | 75.61% cumulative |
| `Journal.AppendBatch` | 20.37% cumulative |
| `compileCommand` | 18.66% cumulative |
| `NewOrderWithSpec` | 13.65% cumulative |
| `command.appendEncode` | 13.11% cumulative |

## 瓶颈与崩溃记录

- 初次 latency-journaling full 运行因逐命令 fsync 预计耗时数小时，被手动中断；
  该次没有 overall `/usr/bin/time` footer。
- group commit 修复后，latency-journaling 5 场景可完成，但 fsync/write batch 仍是
  offered-rate 目标无法达成的主因。
- `latency_multi_symbol_large` p99 `101.810 ms`，是普通 latency 中最明显的长尾；
  需要进一步分解 symbol sharding、map/treap 更新和调度抖动。
- `latency_commands_multi_symbol_huge` worst `6.619 ms`，
  `avalanche_multi_symbol_medium` worst `2.063 ms`，说明低频极端长尾仍存在。
- `hiccup_margin` nearly 100% 超阈值，确认 `500K/s` 配置已超过当前单 worker 能力。
- huge persistence/journaling 阶段 swap 接近耗尽但没有 OOM；后续压测应隔离其他
  常驻服务，并预留更充足的物理内存和 swap。

## 文件索引

权威结果文件：

- `results/*.json`：44 个场景的完整原始指标，包含所有 histograms、内存、GC、
  workload、validation 和 recovery 数据。
- `full-matrix-final.log`：44 个场景按执行顺序汇总的最终日志。
- `full-matrix-metrics.tsv`：44 行、118 列，展开所有单档标量性能指标。
- `scenario-config-validation.tsv`：有效 scenario 配置与 validation/hash 明细。
- `throughput-iterations.tsv`：13 个 throughput iteration 明细。
- `latency-rates.tsv`：10 个 offered-rate 明细，包含全部延迟分位数。
- `command-latency-by-operation.tsv`：overall 与 operation 级全部延迟分位数。
- `command-latency-top-slow.tsv`：9 个场景各 100 条最慢命令。
- `persistence-iterations.tsv`：5 个 snapshot round-trip iteration。
- `journaling-iterations.tsv`：6 个 WAL replay iteration。
- `hiccup-samples.tsv`：128 个 hiccup 记录样本。
- `scenario-run-index.tsv`：场景开始时间和结果时长索引。
- `environment.log`：机器、Go、git 和资源快照。

`full-matrix.log` 是中断前的 staging log；`full-matrix-final.log` 是最终 44 场景日志。

## 复现

```sh
cd benchmark
make build

./bin/perfbench -family latency-journaling -scale full \
  -warmup-cycles 1 -max-latency-rates 1 -gomaxprocs 4 \
  -out ../docs/testing/2026-12-03-exchange-core-full-matrix/results

./bin/perfbench -family throughput-journaling -scale full \
  -iterations 1 -gomaxprocs 4 \
  -out ../docs/testing/2026-12-03-exchange-core-full-matrix/results

./bin/perfbench -family orderbook-throughput -scale full \
  -iterations 1 -gomaxprocs 4 \
  -out ../docs/testing/2026-12-03-exchange-core-full-matrix/results
```

其他 family 的 staging log 位于同目录 `full-matrix.log`。

## 边界

- standalone benchmark engine 没有模拟 account/risk 层，因此 exchange-core 的全局
  余额归零检查不可用；JSON 明确记录
  `balance_check=not_available_in_standalone_matching_core`。
- move/reduce 是 cancel + reinsert，不是原生 amend。
- 价格和数量仍为 `float64`，不代表生产定点数路径。
- 一次 full matrix 使用单次 iteration/rate，适合发现瓶颈和回归，不等价于生产容量
  承诺；最终容量结论仍需隔离机器上的多轮统计和 CPU pinning。
