# Matching Engine Benchmark Integration Test Record

日期：2026-12-03

工作树：
`/home/halllo-max/projects/crypto-exchange-worktrees/benchmark-integration`

分支：`feat/benchmark-integration`

基线提交：`945cf5fd659ba8f598ee50785305c0f1dd470cbf`

Benchmark 提交：
`424e4e5649652febb5b0c4c80859d74c4654131e`

## 1. 接入范围

本轮只测单交易对的纯内存撮合核心 `internal/engine.Orderbook`，不经过
Gateway、Sequencer、WAL、Kafka 和持久化层。

新增内容：

- Go cgo `c-shared` 适配器：`source/backend-final/cmd/mebenchadapter`。
- 构建脚本：`source/backend-final/scripts/build-mebench-adapter.sh`。
- `engine_on_batch` 批量入口，避免逐消息 cgo 跨语言开销。
- NEW、CANCEL、MODIFY、IOC residual 和六类 benchmark report 映射。
- `BestBidPrice`、`BestAskPrice`、`DepthAtPrice` 直接读取真实订单簿状态。
- 可选的 Go CPU profile、heap profile 和 `runtime.MemStats` 输出。
- 可关闭成交历史保留，避免 `Orderbook.trades` 在长期运行中无界增长。

适配器按整数 tick 和整数数量直接映射到当前 `float64` 字段，并把 benchmark
market rules 设为 `PriceTick=1`、`BaseLotSize=1`。这保证 canonical workload
范围内的价格和时间优先级无损，但没有改变生产引擎仍使用浮点价格的事实。

## 2. 环境配置

安装日志：`logs/apt-install.log`

完整环境：`logs/environment.log`

| 项目 | 版本/配置 |
|---|---|
| OS | Linux x86_64, kernel 7.0.0-28-generic |
| CPU | QEMU Virtual CPU, 32 vCPU |
| Memory | 62 GiB total, 4 GiB swap |
| Go | 1.26.11 |
| Python | 3.12.3 |
| Clang | 18.1.3 |
| GCC/G++ | 14.2.0 |
| CMake | 3.28.3 |
| Boost | 1.83 headers |
| Rust | 1.93.1 |
| Autotools | autoconf 2.71, automake 1.16.5, libtool 2.4.7 |

本轮补齐的依赖：

- `cmake`
- `libboost-dev`
- `autoconf`
- `automake`
- `libtool`
- `gcc-14`
- `g++-14`

## 3. 验证结果

| 项目 | 结果 | 时间 | 最大 RSS | 日志 |
|---|---|---:|---:|---|
| Harness 构建 | PASS | 9.24s | 205,612 KiB | `logs/harness-build.log` |
| Conformance baselines 构建 | PASS | 72.99s | 380,296 KiB | `logs/conformance-baselines-build.log` |
| Adapter 首次构建 | PASS | 7.35s | 317,860 KiB | `logs/adapter-build.log` |
| Adapter 最终构建 | PASS | 0.31s | 27,408 KiB | `logs/adapter-build-final.log` |
| 普通全量测试 | PASS | 5.59s | 226,068 KiB | `logs/all-tests-final.log` |
| Race Detector 全量测试 | PASS | 50.11s | 242,528 KiB | `logs/race-tests-final.log` |
| MySQL/ClickHouse/Kafka integration + race | PASS | 16.51s | 207,000 KiB | `logs/integration-tests-final.log` |
| `go vet ./...` | PASS | 0.35s | 42,692 KiB | `logs/go-vet-final.log` |
| `cmd/exchange` 构建 | PASS | 2.33s | 264,572 KiB | `logs/exchange-build-final.log` |
| Benchmark conformance gate | PASS | 144.59s | 52,652 KiB | `logs/conformance-gate-final.log` |
| 五场景 full challenge | PASS | 约 7 分钟 | 约 509 MiB | `logs/challenge-*.log` |
| 最终 normal audit smoke | PASS | 6.52s | 499,320 KiB | `logs/final-smoke-audit.log` |

Race Detector 命令：

```sh
go test -race -count=1 ./...
```

Integration 测试使用独立 schema
`crypto_exchange_benchmark_integration`，未清空共享业务库；测试完成后已删除
该 schema。设置与清理记录见 `logs/integration-schema-setup.log`。

## 4. Conformance

结果：

- Report stream：34/34 PASS。
- Book-state audit：33/33 可审计用例 PASS。
- 深扫 `deep_recursive_sweep_5000` 按 gate 规定只做 report audit。
- 最终 verdict：`CONFORMANT`。

完整逐项输出：
`logs/conformance-gate-final.log`

Oracle 缓存：
`conformance-oracle.json`

## 5. Full Challenge

运行参数：

- Seed：23
- 每场景：1,000,000 new orders，约 1,996,097 messages。
- Perf：每场景 10 次。
- Audit：每场景 1 次。
- `GOMAXPROCS=4`
- `GOGC=100`

| 场景 | Median M/s | Stdev | Min | Max | Trades | Hash | Audit | Verdict |
|---|---:|---:|---:|---:|---:|---|---|---|
| static | 2.381150 | 0.035221 | 2.305404 | 2.444635 | 827 | PASS | PASS | VALID |
| normal | 1.855507 | 0.072352 | 1.627287 | 1.894018 | 62,474 | PASS | PASS | VALID |
| swing-25 | 1.798791 | 0.022354 | 1.764925 | 1.833484 | 66,908 | PASS | PASS | VALID |
| swing-40 | 1.856553 | 0.032834 | 1.772319 | 1.887978 | 68,803 | PASS | PASS | VALID |
| flash-crash | 1.973588 | 0.026305 | 1.921147 | 2.008617 | 70,178 | PASS | PASS | VALID |

Worst-case throughput：

`1.798791 M msgs/s`，最弱场景为 `swing-25`。

每个场景的 10 次 timed run：

- 逐轮指标：`challenge-results.tsv`
- 场景统计：`challenge-statistics.log`
- Challenge 整体 CPU/RSS/fault/context-switch：
  `challenge-resource-summary.tsv`
- 55 个原始 result JSON：`raw-results/`

Challenge 整体资源：

| 场景 | CPU% | Challenge wall | Max RSS | Major faults | Minor faults | Swaps |
|---|---:|---:|---:|---:|---:|---:|
| static | 94% | 162.30s | 508,544 KiB | 0 | 1,647,723 | 0 |
| normal | 88% | 62.19s | 498,396 KiB | 0 | 1,612,102 | 0 |
| swing-25 | 88% | 63.49s | 501,756 KiB | 0 | 1,647,110 | 0 |
| swing-40 | 87% | 62.93s | 501,420 KiB | 0 | 1,650,921 | 0 |
| flash-crash | 70% | 74.01s | 499,628 KiB | 0 | 1,658,211 | 0 |

这里的 challenge wall 包含每场景 11 个独立 harness 进程的启动、workload
加载和 audit。timed window 只有约 0.8-1.2 秒，逐轮值见 TSV。

## 6. GC 与内存

GC trace：

- 五场景日志：`logs/gc-*.log`
- 汇总：`gc-resource-summary.tsv`

MemStats：

- 五场景日志：`logs/memstats-*.log`
- 汇总：`memstats-summary.tsv`

| 场景 | Active orders | Ask levels | Bid levels | Heap inuse | Go Sys | GCs | Avg pause | GC CPU | Unreleased idle | RSS |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| static | 41,787 | 40 | 46 | 13.55 MiB | 20.62 MiB | 45 | 0.188 ms | 2.31% | 0.17 MiB | 440,780 KiB |
| normal | 5,500 | 83 | 236 | 4.37 MiB | 12.62 MiB | 82 | 0.148 ms | 1.57% | 0.25 MiB | 436,668 KiB |
| swing-25 | 2,574 | 226 | 1,151 | 4.28 MiB | 16.62 MiB | 76 | 0.114 ms | 0.98% | 0.44 MiB | 437,660 KiB |
| swing-40 | 1,417 | 172 | 848 | 4.18 MiB | 12.43 MiB | 77 | 0.229 ms | 1.59% | 0.48 MiB | 437,584 KiB |
| flash-crash | 493 | 82 | 312 | 3.91 MiB | 12.62 MiB | 71 | 0.128 ms | 0.93% | 0.85 MiB | 438,508 KiB |

结论：

- GC CPU 占比为 0.93%-2.31%，没有出现 GC 抖动主导吞吐。
- 单次平均暂停约 0.11-0.23 ms。
- `HeapIdle - HeapReleased` 最多约 0.85 MiB，短时运行未观察到明显碎片累积。
- Go 自身 `Sys` 只有约 12-21 MiB；进程 RSS 约 437-509 MiB，主要来自
  harness 保留全部 report，而不是撮合核心堆。
- 无 OOM、无 swap 使用、无 benchmark crash。

## 7. CPU 与 Allocation Profile

标准 profile：

- 优化前 CPU：`profiles/adapter-normal-cpu-env.pprof`
- 优化前 heap：`profiles/adapter-normal-heap-env.pprof`
- 优化后 CPU：`profiles/adapter-normal-nohist-cpu.pprof`
- 优化后 heap：`profiles/adapter-normal-nohist-heap.pprof`
- Top 文本：`profiles/*-top.txt`

CPU profile 的总样本中约 43.9% 落在 Go runtime 一次性
`internal/runtime/cgroup.parseCPUMount`，属于共享库启动/runtime 初始化污染。
只聚焦 `main.engine_on_batch` 时，匹配路径样本约占总量 35.83%。

匹配路径主要热点：

| 路径 | Flat/Cumulative 观察 |
|---|---|
| `Orderbook.PlaceLimitOrder` | cumulative 18.07% |
| `handleNewOrder` | cumulative 21.18% |
| `handleCancel` | cumulative 9.35% |
| `CancelOrderByIDAt` | cumulative 5.92% |
| map 写入、扩容、哈希 | 约 10% 量级 |
| cgo call / report push | 约 3%-5% |

Allocation profile：

| 分配点 | Alloc space | 占比 |
|---|---:|---:|
| `NewOrderWithSpec` | 133.02 MB | 66.68% |
| `NewLimit` | 49.50 MB | 24.82% |
| `Orderbook.match` 返回 trades | 14.50 MB | 7.27% |
| 总分配 | 199.47 MB | 100% |

当前最大可控优化空间仍是每笔 NEW/MODIFY 的 `Order` 分配和价格档位创建。
benchmark adapter 每次调用都构造新 `Order`，这是下一阶段对象池或核心 API
批处理的优先优化点。

## 8. 优化与回退分析

### 8.1 cgo 边界

逐消息 cgo 会把 Go runtime entry 成本计入吞吐。适配器最终使用
`engine_on_batch`，并在 batch 内收集 report 后一次跨 cgo push。

### 8.2 无界成交历史

初始 profile 显示 `Orderbook.trades` 永久保存所有成交，normal 场景结束时
仍占用约 10 MiB，并且长期运行会无界增长。

新增 `NewOrderbookWithTradeHistory(false)` 后，benchmark 仍从调用返回的
`[]TradeEvent` 生成 report，但不再保留全量内存归档。

相同 `GOMAXPROCS=2`、`GOGC=100`、带 profile 的 normal 对比：

| 指标 | 保留历史 | 关闭历史 | 变化 |
|---|---:|---:|---:|
| 吞吐 | 1.57 M/s | 1.62 M/s | +3.03% |
| Max RSS | 470,640 KiB | 438,240 KiB | -6.88% |
| Total alloc | 251.78 MB | 199.47 MB | -20.78% |
| Heap in-use | 13.12 MiB | 2.45 MiB | -81.34% |

### 8.3 Runtime 调参

100k normal 短跑：

| 配置 | Throughput | Max RSS |
|---|---:|---:|
| GOMAXPROCS=2, GOGC=50 | 1.76 M/s | 75,172 KiB |
| GOMAXPROCS=2, GOGC=100 | 1.83 M/s | 77,268 KiB |
| GOMAXPROCS=2, GOGC=200 | 1.80 M/s | 80,820 KiB |
| GOMAXPROCS=4, GOGC=100 | 1.88 M/s | 77,248 KiB |

Full normal：

| 配置 | Throughput | Max RSS |
|---|---:|---:|
| GOMAXPROCS=2 | 1.71 M/s | 436,760 KiB |
| GOMAXPROCS=4 | 1.83 M/s | 436,480 KiB |
| GOMAXPROCS=8 | 1.80 M/s | 436,512 KiB |

最终采用 `GOMAXPROCS=4`、`GOGC=100`。

一次 `GOMAXPROCS=1` 的 100k 短跑降到 0.16 M/s。日志：
`logs/tune-nohist-p1-g100-100k.log`。CPU profile 同时显示 Go runtime
`cgroup.parseCPUMount` 占比异常高，因此该结果更像共享库启动/runtime
初始化污染，而不是 1 P 下的稳态撮合性能。后续生产配置不应仅凭该短跑选择
单 P。

## 9. 索引负担

- `static` 有 41,787 个活动订单，但只有 86 个价格档位；主要压力是订单 map
  和 FIFO 链表，价格 treap 档位较少。
- `swing-25` 只有 2,574 个活动订单，却有 1,377 个价格档位；这是最弱吞吐
  场景，说明宽价格范围下的 treap 层级和 cache miss 比单纯订单数更关键。
- `swing-40`、`flash-crash` 的活跃订单和档位都更低，吞吐恢复到
  1.86-1.97 M/s。
- 当前 `orders map + askLimits map + bidLimits map + 两棵 treap` 是主要索引
  负担。后续可评估 tick ladder + bitmap、best-price cache 和分层对象池。

## 10. 已发现问题

1. 首次 `go vet` 报告适配器使用 `uintptr` 做 C 数组步进：
   `possible misuse of unsafe.Pointer`。已改为 `unsafe.Add`。记录：
   `logs/vet-unsafe-pointer-failure.log`。
2. 初始成交历史无界保留，已通过可配置关闭路径修复并记录前后 profile。
3. Go profile 包含一次性 cgroup 初始化热点，分析撮合路径时必须聚焦
   `engine_on_batch`，不能直接使用全进程 flat 排名。

未观察到：

- 撮合结果 divergence。
- data race。
- book-state mismatch。
- OOM、swap 抖动或 harness crash。

## 11. 复现命令

构建适配器：

```sh
cd source/backend-final
./scripts/build-mebench-adapter.sh
```

构建 harness：

```sh
cd /home/halllo-max/projects/crypto-exchange/external/benchmarks/matching-engine-benchmark
CC=clang CXX=clang++ cmake -S . -B build-clang -DCMAKE_BUILD_TYPE=Release
cmake --build build-clang -j 8
```

Conformance：

```sh
python3 scripts/conformance_check.py \
  /home/halllo-max/projects/crypto-exchange-worktrees/benchmark-integration/source/backend-final/bin/mebenchadapter.so
```

Full challenge：

```sh
GOMAXPROCS=4 ME_GOGC=100 \
python3 scripts/run_challenge.py \
  --engine /home/halllo-max/projects/crypto-exchange-worktrees/benchmark-integration/source/backend-final/bin/mebenchadapter.so \
  --perf-runs 10
```

CPU/heap/memstats：

```sh
GOMAXPROCS=4 ME_GOGC=100 \
ME_CPUPROFILE=/tmp/adapter-cpu.pprof \
ME_MEMPROFILE=/tmp/adapter-heap.pprof \
ME_MEMSTATS=1 \
./harness --engine /path/to/mebenchadapter.so --scenario normal --mode perf
```

## 12. 剩余风险

- 当前生产撮合核心仍使用 `float64` 价格和数量。benchmark 映射只在已测整数
  域内安全，不构成生产定点改造。
- Benchmark 是单品种测试，不覆盖多品种 Router、Sequencer、WAL、Kafka 和
  Gateway。
- 本轮每场景约 200 万 messages，不等于数小时或数天的内存碎片 soak。
- 进程最大 RSS 主要包含 harness report 收集；不能把 500 MiB 全部归因于 Go
  撮合核心。
- cgroup 初始化热点只影响 profile 解释，不应作为撮合算法的 CPU 热点。

## 13. 产物索引

- `logs/`：全部测试、GC、challenge 和构建日志。
- `profiles/`：CPU、heap pprof 与 top 文本。
- `raw-results/`：55 个 full challenge result JSON。
- `challenge-results.tsv`：55 次运行逐轮指标。
- `challenge-statistics.log`：场景统计。
- `challenge-resource-summary.tsv`：challenge CPU/RSS/fault/context switch。
- `gc-resource-summary.tsv`：GC cycle、heap 和 CPU 汇总。
- `memstats-summary.tsv`：最终 Go MemStats、活动订单和价格档位。
- `conformance-oracle.json`：本轮 conformance oracle。
