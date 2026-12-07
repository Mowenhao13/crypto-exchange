# Exchange-Core Integrated Performance Framework

本目录把 `external/exchange-core` 的集成式性能测试框架迁移为当前 Go 交易所可运行的
benchmark module。

原框架不是 JMH，而是基于 JUnit、调度发送器、HdrHistogram 和自定义 correctness
checks 的集成式性能测试。本实现使用 HdrHistogram 风格的 bounded log-linear
histogram，并保留其测试族、数据规模、执行 preset、吞吐与延迟指标，以及
snapshot/journal/replay 路径。

## 目录

```text
benchmark/
  exchangecore/       场景定义、生成器、执行器、runner、指标和测试
  cmd/perfbench/      CLI
  configs/scenarios.json
  Makefile
  README.md
```

## 44 个迁移场景

| Family | 数量 | 原 exchange-core 对应 |
|---|---:|---|
| throughput | 6 | `PerfThroughput` |
| latency | 5 | `PerfLatency` |
| command-latency | 5 | `PerfLatencyCommands` |
| avalanche | 4 | `PerfLatencyCommandsAvalanche` |
| hiccup | 1 | `PerfHiccups` |
| persistence | 5 | `PerfPersistence` |
| journaling | 6 | `PerfJournaling` |
| latency-journaling | 5 | `PerfLatencyJournaling` |
| throughput-journaling | 5 | `PerfThroughputJournaling` |
| orderbook-throughput | 2 | `ITOrderBookDirectImpl` 入口的高负载场景 |

完整机器可读列表：

- `configs/scenarios.json`
- `go run ./cmd/perfbench -list`

## 标准数据规模

`full` 档保留 exchange-core 的标准规模：

| Plan | Symbols | Users | Accounts | Prefill | Commands |
|---|---:|---:|---:|---:|---:|
| single spot/margin | 1 | 1,000 | 2,000 | 1,000 | 3,000,000 |
| peak | 100 | 5,000 | 10,000 | 10,000 | 3,000,000 |
| medium | 10,000 | 1,000,000 | 3,300,000 | 1,000,000 | 3,000,000 |
| large | 50,000 | 3,000,000 | 10,000,000 | 3,000,000 | 3,000,000 |
| huge | 100,000 | 10,000,000 | 33,000,000 | 30,000,000 | 10,000,000 |
| journaling-small | 1,000 | 50,000 | 100,000 | 50,000 | 3,000,000 |

`smoke` 档只缩小数量，不改变场景形状：

- Benchmark commands 最多 20,000。
- Prefill 最多 5,000。
- Symbols 最多 200。
- Throughput iterations 最多 3。
- Latency rates 最多 3 档。

## 执行配置

原 exchange-core 的 preset 映射如下：

| Preset | Ring | RE | ME | Group limit | Wait | OrderBook |
|---|---:|---:|---:|---:|---|---|
| base | 16K | 1 | 1 | 256 | blocking | Naive |
| latency | 2K | 1 | 1 | 256 | busy-spin | Direct |
| throughput | 64K | 2 | 4 | 4096 | busy-spin | Direct |

Go 映射：

- `MatchingEngines` 对应按 symbol shard 的 single-writer worker 数。
- `RingBufferSize` 对应每 worker 的有界 task queue。
- `MessagesInGroupLimit` 对应吞吐 WAL/执行 batch。
- `WaitStrategy`、`L2RefreshDepth` 和 `SendL2ForEveryCommand` 保留为配置指标。
- 当前项目没有独立 Risk Engine；`RiskEngines` 保留用于对齐原场景配置，实际测量覆盖
  OrderBook、symbol sharding、WAL、snapshot 和 replay。

## 工作负载

生成器是确定性的，默认 seed 为 23。

默认生命周期近似 exchange-core 公布的混合比例：

- 9% GTC
- 约 3% IOC/FOK
- 6% cancel
- 约 82% move
- 少量 reduce 和 FOK-budget 流量

多品种使用 Pareto 权重分布，热门 symbol 获得更多消息。move/reduce 使用
`Orderbook.MoveOrderByIDAt` 单锁原地路径，状态语义等价于 cancel + reinsert，
但不再拆分订单池、订单索引和撮合匹配步骤。

稳定流动性订单位于 BBO，生命周期订单位于远离 BBO 的价位，保证 cancel/move/reduce
引用稳定；IOC 和 avalanche 场景负责制造成交与多档扫盘。

## 指标定义

### Throughput

每轮在 prefill 完成后调用一次 GC，然后同步提交全部 benchmark commands：

```text
Million commands/s = command_count / elapsed_seconds / 1,000,000
```

输出：

- 每轮 M/s
- average
- median
- population standard deviation
- min / max

### Offered-rate latency

发送器按目标 rate 计划时间戳：

- 默认 warmup rate：1M commands/s
- 默认正式扫描：200K/s 起步，每档 +100K/s
- 每档提交完整 workload
- p50 达到 10ms 后停止

延迟定义为：

```text
completion_monotonic_time - scheduled_send_monotonic_time
```

输出：

- p50
- p90
- p95
- p99
- p99.9
- p99.99
- worst

计划时间戳会被保留，因此调度器自身落后时会进入后续命令的延迟，保留
coordinated-omission 特性。

### One-command latency

每次只允许一个命令在途，按 operation 分组输出同一组 percentile，并维护最慢 100
个命令。

### Hiccup

默认固定 500K commands/s，记录超过 200µs 的完成延迟、最大 hiccup 和样本。

`hiccup_margin` 额外输出 `hiccups.by_operation`：

- 每个命令类型的精确命令数量和频率
- 按 offered rate 折算的命令类型频率
- 该类型的完成延迟分位数

命令数量在 benchmark 前扫描 workload 得到，不占用热路径。按类型延迟按确定性的
`latency_sample_stride=64` 采样，即每 64 条完成命令采样 1 条。采样记录使用无锁、
固定桶 histogram，不产生分配；完成时间戳在进入统计逻辑前已经确定。

### Persistence

- 在 benchmark workload 修改订单簿前直接遍历 live orderbook 写盘。
- 使用 Snapshot V3 chunk stream + Bundle V2，全程只有有界 chunk buffer，不再构造
  完整 `EngineSnapshot` 或 `[]OrderSnapshot` 快照树。
- benchmark 按 4 个 matching worker 写独立 shard bundle，并行编码、fsync 和恢复；
  每个 shard 内仍按 symbol 与价格时间优先顺序确定编码。
- 每个 shard 一次文件 fsync、一次 rename、一次目录 sync。
- 读取时流式解码并直接构建目标 orderbook；checksum 全部通过前不提交目标状态。
- 已由 snapshot codec 校验的 order 级不变量使用 validated restore 快速路径，
  仍保留索引结构、level volume 和 crossed-book 检查。
- 校验 prefill state hash。
- 原始和恢复后的工作负载分别测量 M/s。
- 校验最终 state hash 相同。

### Journaling

- prefill 后创建 snapshot。
- benchmark 期间每个 worker 写入 WAL。
- WAL 使用 `AppendBatch -> Future.Wait` durability API；只有覆盖该批次的
  `fdatasync` 完成后，命令才能 apply 或 ACK。
- `journaling` 与 `throughput-journaling` 使用 async writer，每 worker 最多保留
  2 个 in-flight batch，使下一批编码与当前批 `fdatasync` 重叠。
- `latency-journaling` 使用相同的 Future API 和 group batch，但采用 inline
  durable 路径，避免低队列深度下 writer goroutine 的 park/wake 长尾。
- snapshot 使用 worker shard bundle；恢复时各 worker 的独立 WAL 并行 replay。
- WAL record 在 durable sequencing 前已经验证，因此 recovery 使用 trusted decode；
  每个 market 按 batch 应用，一次 orderbook 写锁处理整批，避免逐命令 public API
  重复校验、加锁和事件路径。
- 恢复时 Restore snapshot，再从 snapshot 后 WAL index replay。
- 校验 replay state hash。

## Correctness checks

每轮执行后：

- 所有命令必须成功。
- 每个 symbol 的 bid 不得大于等于 ask。
- 对同一 workload 重复执行必须得到相同 state hash。
- snapshot restore 前后 prefill hash 必须一致。
- 原始 benchmark 和恢复后 benchmark 的最终 hash 必须一致。
- journal replay 后 hash 必须一致。

exchange-core 的全局账户余额归零检查当前无法直接复用，因为本项目的 standalone
matching core 不维护模拟用户余额。JSON 中的 `balance_check` 会明确标注这一点，
不会伪造通过。

## 快速验证

```sh
cd benchmark
make test
make test-race
make list
```

### Move 专项基准

`BenchmarkMoveCommand` 使用纯 move workload，分别测量：

- `executor_command_move`：`CommandMove` 直接执行路径的成本。
- `engine_submit_sync`：额外包含 worker 队列、goroutine 调度和同步响应。
- 对应的 `_throughput` 子基准：不插入逐操作计时器，用于准确的 `ns/op` 和
  allocation/profile 对比。

基准按 `1k / 10k / 50k / 100k / 300k` prefill 订单分级，价格范围随订单量扩大，
用于观察价格索引在数据量增长时的扩展性。

运行：

```sh
make bench-move
```

基准同时输出 `ns/op`、p50/p99/p99.9、allocation、GC 次数、GC 后 heap in-use
和 heap sys。需要 CPU、heap profile 时，可直接向 `go test` 传入
`-cpuprofile` 和 `-memprofile`。

B-Tree 变体通过构建标签选择：

```sh
# B=16，节点较小时线性查找，否则二分查找
go test -tags=btree_hybrid ...

# B=32，纯二分查找
go test -tags=btree_b32 ...

# B=32，混合查找
go test -tags='btree_b32 btree_hybrid' ...
```

默认构建为 `B=16`、纯二分查找。

全部 44 场景 smoke：

```sh
make perf-smoke
```

单场景：

```sh
go run ./cmd/perfbench \
  -scenario throughput_margin \
  -scale smoke \
  -gomaxprocs 4 \
  -iterations 1 \
  -out results
```

单 family：

```sh
go run ./cmd/perfbench \
  -family latency \
  -scale smoke \
  -gomaxprocs 6 \
  -cpuprofile cpu.pprof \
  -memprofile heap.pprof \
  -out results
```

多品种 latency 默认使用 4 个 matching worker，建议至少预留
`MatchingEngines + 2` 个 P（本组场景为 6），分别留给定速 producer 和 runtime
控制路径。worker 数达到 `GOMAXPROCS` 时仍有短 handoff spin 降级路径，但持续
`200K/s` 的正式指标应优先使用 6 P。

标准 full 规模：

```sh
BENCH_SCALE=full GOMAXPROCS=6 go test \
  -tags=perf -v -timeout=24h ./exchangecore
```

full 档包含 30M prefill、33M accounts 的 huge 场景，建议在隔离 CPU、充足大页和
24GiB 以上进程内存预算的压测机上执行。

## JSON 输出

CLI 对每个场景写一个 JSON：

```text
results/<scenario>.json
```

包含：

- 完整 scenario/config
- workload command mix
- runtime memory before/after
- validation
- throughput / latency / hiccup / persistence / journaling 指标

`go test -tags=perf` 则把摘要写入 test log，并使用相同 runner。

## 当前适配边界

- 当前 Go 引擎没有独立账户/风险校验层，因此 risk engine 的摊销成本未包含。
- FOK-budget 使用 Go 引擎已有的 base-quantity FOK 近似。
- move/reduce 使用原生单锁 move，并保持丢队列优先级、同 ID 重挂的等价语义。
- 当前价格/数量仍为 `float64`，生产定点化不在本 benchmark migration 范围内。
