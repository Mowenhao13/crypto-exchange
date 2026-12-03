# Exchange-Core Integrated Performance Framework Test Record

日期：2026-12-03

工作树：
`/home/halllo-max/projects/crypto-exchange-worktrees/benchmark-integration`

分支：`feat/benchmark-integration`

迁移目标：

- 从 `external/exchange-core` 迁移集成式 perf 测试框架。
- 保留全部 perf 测试族、标准数据规模、执行 preset 和指标定义。
- 在独立 `benchmark/` 目录中提供 Go 可运行实现。

## 实现范围

Benchmark module：

- `benchmark/exchangecore/config.go`
- `benchmark/exchangecore/generator.go`
- `benchmark/exchangecore/executor.go`
- `benchmark/exchangecore/runner.go`
- `benchmark/exchangecore/persistence.go`
- `benchmark/exchangecore/journaling.go`
- `benchmark/exchangecore/histogram.go`
- `benchmark/exchangecore/perf_test.go`
- `benchmark/cmd/perfbench/main.go`
- `benchmark/configs/scenarios.json`
- `benchmark/README.md`

共迁移 44 个场景：

| Family | 数量 |
|---|---:|
| throughput | 6 |
| latency | 5 |
| command-latency | 5 |
| avalanche | 4 |
| hiccup | 1 |
| persistence | 5 |
| journaling | 6 |
| latency-journaling | 5 |
| throughput-journaling | 5 |
| orderbook-throughput | 2 |

执行后端：

- 按 symbol shard 的 multiple single-writer workers。
- 每 worker 独立 OrderBook、active order index 和可选 WAL。
- GTC/IOC/FOK、cancel、move、reduce 生命周期。
- group batch 吞吐路径和逐命令延迟路径。
- snapshot disk write/load/restore。
- snapshot + WAL replay。

## 最终测试结果

| 测试 | 结果 | 时间 | 最大 RSS | 日志 |
|---|---|---:|---:|---|
| 普通单元测试 | PASS | 0.43s | 88,140 KiB | `unit-tests.log` |
| Race Detector | PASS | 1.85s | 96,892 KiB | `race-tests.log` |
| `go vet ./...` | PASS | 约 0.1s | 23,660 KiB | `go-vet.log` |
| 44 场景 smoke perf suite | PASS | 141.16s | 90,808 KiB | `all-perf-smoke-final.log` |
| Full throughput margin | PASS | 6.45s | 490,464 KiB | `full-throughput-profile-final.log` |
| Full latency margin | PASS | 23.58s | 496,108 KiB | `full-latency-margin-final.log` |
| Full persistence margin | PASS | 13.09s | 490,204 KiB | `full-persistence-margin-final.log` |
| Full journaling margin | PASS | 20.76s | 527,572 KiB | `full-journaling-margin-final.log` |
| Full throughput journaling margin | PASS | 14.22s | 494,220 KiB | `full-throughput-journaling-margin-final.log` |

44 场景 smoke suite 的 44 个 perf subtest 全部 PASS。

## Full 标准规模结果

所有 full 测试使用：

- 1 symbol
- 1,000 users / 2,000 accounts
- 1,000 prefill orders
- 3,000,000 benchmark commands
- `GOMAXPROCS=4`

为控制完整矩阵执行时间，本轮 full 验证使用 `iterations=1`；场景定义仍保留
exchange-core 原始的 10/25/32/50 次迭代配置。

### Throughput

```text
0.534 M commands/s
3,000,000 commands
```

日志：`full-throughput-profile-final.log`

### Offered-rate latency

目标 200K commands/s：

| 指标 | 延迟 |
|---|---:|
| p50 | 0.052 ms |
| p99 | 0.150 ms |
| p99.99 | 1.568 ms |
| worst | 2.007 ms |
| achieved throughput | 199,999 commands/s |

本轮使用 1 个 warmup cycle、1 个正式 rate 档。场景定义保留原始 16 个 warmup
cycles 和 200K/s 起步、100K/s 递增的完整扫描。

日志：`full-latency-margin-final.log`

### Persistence

| 指标 | 结果 |
|---|---:|
| Snapshot bytes | 85,520 |
| Original throughput | 0.465 M/s |
| Restored throughput | 0.521 M/s |
| Restored ratio | 1.12 |
| Prefill hash | PASS |
| Final hash | PASS |

日志：`full-persistence-margin-final.log`

### Journaling recovery

| 指标 | 结果 |
|---|---:|
| Journal bytes | 486,262,900 |
| Original journaled throughput | 0.229 M/s |
| Replay throughput | 0.446 M/s |
| Replay ratio | 1.95 |
| Snapshot + journal hash | PASS |

日志：`full-journaling-margin-final.log`

### Throughput with disk journaling

```text
0.225 M commands/s
```

日志：`full-throughput-journaling-margin-final.log`

## Smoke 指标范围

最终 smoke suite：

```text
44 perf subtests PASS
wall time: 141.16s
max RSS: 90,808 KiB
major faults: 4
swaps: 0
```

### Throughput families

全部 throughput / throughput-journaling / orderbook 场景的 median 范围为：

```text
0.281 - 1.274 M commands/s
```

### Command latency

普通 per-command latency 场景：

```text
p50:  1.83 - 4.31 us
p99: 19.58 - 32.82 us
worst: 126.8 - 410.2 us
```

Avalanche IOC：

```text
p50: 1.85 - 2.14 us
p99: 18.54 - 27.48 us
worst: 201.9 - 676.4 us
```

### Hiccup

500K/s smoke cycle：

```text
hiccups > 200us: 19,989 / 20,000
worst: 14.319 ms
```

这说明当前单 matching worker 在 500K/s、单命令串行语义下已明显饱和。hiccup
不是 Go GC 抖动，而是 offered rate 超过该配置的实际可持续完成速率。

### Latency journaling

初版逐命令 WAL 同步是当时最明显瓶颈：

```text
target: 20,000/s
achieved: 约 1.3K - 3.2K commands/s
p50: 约 6.8s - 8.2s
worst: 约 13.4s - 14.9s
```

该行为来自每个命令一次 WAL fsync。后续已让 latency worker 按
`MessagesInGroupLimit` 聚合命令，每批一次 `AppendBatch/fsync`；延迟仍按计划发送
时间到整批完成时间计算。修复后的 full 矩阵结果见
`docs/testing/2026-12-03-exchange-core-full-matrix/`。

## Workload 生成热点修复

首次 full CPU profile 发现：

```text
workloadGenerator.removeActive: 27.37% flat
```

原因是取消订单时线性扫描 active order slice，生成 300 万命令时退化为 O(n²)。

修复：

- 每个生成订单记录 `activeIndex`。
- 取消时与 slice 尾部交换并回写尾部订单索引。
- 删除复杂度由 O(n) 降为 O(1)。

修复前后：

| 指标 | 修复前 | 修复后 |
|---|---:|---:|
| Full throughput 进程 wall time | 9.10s | 6.45s |
| Full timed throughput | 0.529 M/s | 0.534 M/s |
| `removeActive` CPU 热点 | 27.37% | 已移出 top profile |

## 最终 CPU Profile

Profile：

- `full-throughput-cpu-final.pprof`
- `full-throughput-cpu-final-top.txt`
- `full-throughput-cpu-final-focus.txt`

主要热点：

| 路径 | 总 CPU 占比 |
|---|---:|
| map probe / `matchH2` | 12.39% |
| `bookExecutor.execute` cumulative | 80.06% |
| `Orderbook.PlaceLimitOrder` cumulative | 18.13% |
| `Orderbook.CancelOrderByIDAt` cumulative | 17.22% |
| `compileCommand` cumulative | 11.33% |
| map assign/delete | 约 10% - 11% |
| `cancelLocked` | 10.88% cumulative |

当前核心热点已经从 workload 生成转移到：

- `orders map` 和 `*Limits map` 的哈希、插入和删除。
- Order 对象分配。
- move/reduce 的 cancel + reinsert 双操作。
- `compileCommand` 的 primitive 切片构建。

## Allocation Profile

Profile：

- `full-throughput-heap-final.pprof`
- `full-throughput-heap-final-alloc-top.txt`

总分配约 `1.14 GiB`：

| 分配点 | Alloc | 占比 |
|---|---:|---:|
| `compileCommand` | 486.58 MB | 42.55% |
| `NewOrderWithSpec` | 355.54 MB | 31.09% |
| `GenerateWorkload` | 206.00 MB | 18.01% |
| 其他 | 95 MB | 8.35% |

下一次优化优先级：

1. 预展开并复用 primitive command buffer。
2. Order 对象池。
3. 直接在 engine adapter 中执行 move/reduce，减少中间切片。
4. WAL 可配置 `sync` 策略，区分 latency-safe 和 group-commit 档。

## 适配差异

- 当前项目没有独立 Risk Engine；场景配置保留 RE 数量用于对照，但不测余额风险层。
- 原 exchange-core 的全局 balances 归零检查无法直接复用，因为 Go matching core
  不维护模拟账户余额。测试 JSON 会明确标记。
- FOK-budget 近似为 base-quantity FOK。
- move/reduce 使用 cancel + reinsert。
- HdrHistogram 用 bounded log-linear histogram 近似实现，输出相同 percentile。

## 产物

- `unit-tests.log`
- `race-tests.log`
- `go-vet.log`
- `all-perf-smoke-final.log`
- `full-throughput-profile-final.log`
- `full-latency-margin-final.log`
- `full-persistence-margin-final.log`
- `full-journaling-margin-final.log`
- `full-throughput-journaling-margin-final.log`
- `full-throughput-cpu-final.pprof`
- `full-throughput-heap-final.pprof`
- `full-throughput-cpu-final-top.txt`
- `full-throughput-cpu-final-focus.txt`
- `full-throughput-heap-final-alloc-top.txt`
- `full-json/`
- `scenario-list.log`

## 结论

- 44 个 perf 场景均已进入统一 smoke/full 框架。
- 44 个 smoke perf subtest 全部通过。
- Full 标准规模的主链路均已实际运行并通过。
- snapshot restore 和 snapshot + WAL replay 状态 hash 均一致。
- Race Detector 和 vet 均通过。
- 当前最大性能风险是逐命令 WAL fsync、map/treap 索引和 Order 分配。
