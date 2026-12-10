# 2026-12-10 第二梯队吞吐改造测试记录

实现说明：

```text
docs/architecture/market-data/second-tier-throughput-implementation.md
```

## 主要运行目录

```text
gzip 单 reader 基线:
/var/lib/crypto-exchange/secondtier-test/runs/20261210T041912Z

planner / 分片锁 / compact projection:
/var/lib/crypto-exchange/secondtier-test/runs/20261210T043802Z

prepartition + clearing/outbox 1024, 5 分钟:
/var/lib/crypto-exchange/secondtier-test/runs/20261210T050628Z

prepartition + max-batch-commands 1024, 2 分钟:
/var/lib/crypto-exchange/secondtier-test/runs/20261210T051527Z

Replay 热路径分配优化，2 分钟:
/var/lib/crypto-exchange/secondtier-test/runs/20261210T071746Z

最终 replay 热路径 + liveRefs 压缩，2 分钟:
/var/lib/crypto-exchange/secondtier-test/runs/20261210T073719Z

最终 replay 热路径，5 分钟:
/var/lib/crypto-exchange/secondtier-test/runs/20261210T072643Z
```

预分区源：

```text
/var/lib/crypto-exchange/nasdaq-multisymbol-soak/prepartitioned
```

manifest 校验：

```text
partition_count = 32
sum(partition_messages) = 343,399,559
```

## 验证结论

- 最优 5 分钟平均：`94.8K cmd/s`
- 最优 30 秒窗口：`121.7K cmd/s`
- Sequencer overload：`0`
- Replay errors：`0`
- Account domain errors：`0`
- Account failed batches：`0`
- Kafka published trades == ClickHouse `market_trades`：`213,410`
- MySQL compact projection：`account_reservations=0`、`ledger_entries=0`

## Replay 热路径分配优化

本轮修改集中在 replay 自身，而不是继续增加撮合侧队列：

- worker 复用 partition message buffer、batch planner、command encode buffer 和 response buffer；
- batch planner 每批 `clear` 复用，避免每个子批重新创建 overlay/maps；
- UDS v3 请求头和 batch payload 合并到单个可复用 buffer，避免二次拷贝；
- 成功的 batch response item 不再为空的错误消息逐条分配；
- `liveRefs` 按当前 live order 集合压缩，避免高频撤单使 append-only 索引长期膨胀。

对比结果：

| 运行 | 时长 | commands | 估算平均速率 | p50 | p99 | errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `20261210T051527Z` | 120s | 10,288,166 | 83.9K cmd/s | 67.16ms | 3.90s | 0 |
| `20261210T071746Z` | 120s | 10,894,676 | 90.8K cmd/s | 67.90ms | 1.99s | 0 |
| `20261210T073719Z` | 120s | 12,283,062 | 102.4K cmd/s | 71.81ms | 2.19s | 0 |
| `20261210T072643Z` | 300s | 25,871,833 | 86.2K cmd/s | 68.32ms | 2.74s | 0 |

2 分钟短测已经进入 `100K+`，但 5 分钟持续运行仍回落到约 `86K`，
说明 replay 端分配优化已生效，持续上限仍受 Exchange 侧 Account/Command WAL
同步和 Clearing 追赶能力限制。

Profile 归档：

```text
docs/testing/2026-12-10-second-tier-throughput/profiles/replay-before-hot-path.pprof
docs/testing/2026-12-10-second-tier-throughput/profiles/replay-after-hot-path.pprof
docs/testing/2026-12-10-second-tier-throughput/profiles/exchange-after-replay-hot-path.pprof
```

`replay-before-hot-path.pprof` 对应 `20261210T065516Z`，`alloc_space` 约
`33.20 GB / 25.48M commands`；`replay-after-hot-path.pprof` 对应
`20261210T073719Z`，`alloc_space` 约 `137.63 MB / 12.28M commands`。

最新 Exchange CPU profile 总采样约 `2.58` 核：GC 约 `10.5%`、WAL syscall
约 `8.5%`、MarketData consumer 约 `9.5%`、Sequencer/Market 约 `11.5%`。
CPU 没有打满，持续吞吐的主要限制仍是 Account/Command WAL 的同步尾延迟和
下游分片追赶，而不是 replay 解压。

## 资源指标

- Exchange RSS 约 `2.15 GiB`
- Exchange HWM 约 `2.56 GiB`
- Exchange 线程约 `75`
- 全速运行时 Exchange CPU 约 `2.8–3.3` 核

## Profile 归档

```text
profiles/exchange-before-clearing-batch.pprof
profiles/exchange-under-load-default.pprof
profiles/replay-planner-optimized.pprof
```

查看：

```bash
go tool pprof -top \
  docs/testing/2026-12-10-second-tier-throughput/profiles/exchange-under-load-default.pprof
```

## 异常与边界

- Outbox backlog 在满速 prepartition 压测中仍会增长。
- Account/Command 双 WAL 的同步 I/O 尾延迟仍导致秒级 p99。
- 本轮测试均由 `-duration` 结束，不是完整 ITCH EOF。
