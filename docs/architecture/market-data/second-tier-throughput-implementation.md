# 第二梯队吞吐改造实现与验证

状态：已进入 `100K cmd/s` 区间，但尚未稳定满足第二梯队全部延迟目标。

本文记录 `sharded-soak-8h-diagnosis-and-speedup.md` 第一梯队问题修复，以及为
`100K–350K cmd/s` 第二梯队目标落地的热路径改造。

## 已落地改造

### Outbox / WAL

- Outbox 默认 clearing consumer 与 Kafka named cursor 改用顺序
  `wal.Follower`，正常消费不再从 WAL 段头重扫。
- Follower 缓存段列表、文件句柄和顺序 reader；只 Peek 记录头判断批上限，不消费
  上界外记录。
- 修复 `wal.IterateFrom` 在段边界吞掉 `ErrStopIteration` 后继续扫描后续段的问题。
- Cursor 改为内存推进、250ms 合并落盘；WAL 截断前强制刷新全部 cursor。
- `TruncateConsumed` 默认 1 秒节流，并跳过没有实际推进的 base index 写入。
- Outbox writer batch 默认提升至 1024，clearing 默认 batch 提升至 1024。

顺序消费基准（10,000 条，单条限制读取）：

```text
Follower sequential:     ~6.4 us/op,  ~0.7 KB/op,   7 allocs/op
ReadAfter sequential:   ~90.0 us/op, ~19.9 KB/op, 274 allocs/op
```

### Account / MySQL

- `clearing.Consumer` 聚合终态订单后一次 `ReleaseReservations`。
- `OrderStatusFilled` 不再在 settlement 已删除 reservation 后重复释放。
- `MemoryStore` 新增原生单锁 `ReleaseReservations`，避免大 batch 退化为 N 次锁。
- MySQL `ApplyMutations` 合并跨 WAL record、跨毫秒的单数/复数 reservation release。
- 新增 compact balance projection：

```text
MemoryStore dirty balances
  -> 250ms projection window
  -> user_assets multi-row UPSERT
```

compact 模式下不再逐 mutation 写 MySQL `account_reservations` 和
`ledger_entries`，reservation projection 也不再阻塞撮合准入。

- Account durable 默认 batch 提升至 2048/2ms。
- MySQL user-trades consumer 在 soak 中默认关闭；成交明细持久化路径为
  Kafka -> ClickHouse。

### Gateway / Exchange

- Gateway 全局订单索引改为 64 分片 `orderIndex`，移除 batch 热路径上的全局
  `ex.mu`。
- `EXCHANGE_PRIVATE_DATA_ENABLED=false` 可关闭私有 WebSocket 投影；撮合、
  MarketData、Clearing、Outbox、Kafka 保留。
- Sequencer Command WAL 可配置为 8192 条 / 4 MiB / 5ms collection window。
- Sequencer in-flight 与 request queue 可提升至 131072。

### Replay

- 共享 AIMD 速率控制、短抖动过载退避。
- `commands` 只统计有效完成命令；新增 `command_attempts` 与
  `overload_retries`。
- 清理失败不再强制清零本地 live order，清理结果会回传错误。
- 错误日志改为前 20 条必打 + 分类限频。
- Batch planner 改为 overlay + worker 基础状态懒读取，初始化从
  `O(live_orders)` 降为 `O(batch)`。
- Worker 复用 planner、message、command encode、UDS request 和 batch response
  buffer；空 response item 不再逐条分配。
- `liveRefs` 按当前 live order 集合压缩，避免高频撤单长期保留大量已删除引用。
- ITCH 消息/相关/跳过计数改为每 4096 条批量刷新，不再逐消息写 OTel。
- 新增 `cmd/itchsplit` 与 `-prepartition-dir`：

```text
single ITCH file
  -> one ordered file per static partition
  -> one reader goroutine per partition
  -> partition SPSC ring -> pinned matching worker
```

同股顺序由分区文件顺序保证；跨分区不再经过单 reader 全局路由。

## 实测

所有测试使用隔离 MySQL / ClickHouse / Kafka topic，未污染原 8 小时运行库。

### 演进

| 场景 | 5 分钟平均 | 峰值 30 秒窗口 | p99 |
| --- | ---: | ---: | ---: |
| 初始完整实现，单 reader | `51.3K cmd/s` | 约 `64K` | `100ms` |
| planner / 分片锁 / compact projection | `67.5K cmd/s` | 约 `90K` | `1.27s` |
| prepartition + clearing/outbox 1024 | `94.8K cmd/s` | `121.7K` | `3.19s` |

prepartition + `max-batch-commands=1024` 的短测在 90 秒时达到
`96.9K cmd/s`，2 分钟平均受起步 ramp 影响为 `83.9K cmd/s`。

Replay 热路径优化后的干净测试：

```text
2m: 12,283,062 commands, 102.4K cmd/s, p99 2.19s
5m: 25,871,833 commands, 86.2K cmd/s, p99 2.74s
```

Replay `alloc_space` 从约 `33.20 GB / 25.48M commands` 降至约
`137.63 MB / 12.28M commands`。短窗口已经达到 `100K+`，但持续运行仍受
Exchange 侧 Account/Command WAL 同步和 Clearing 追赶能力限制。

### 最终干净 5 分钟运行

```text
run: /var/lib/crypto-exchange/secondtier-test/runs/20261210T050628Z
messages: 26,796,651
commands: 28,504,776
exchange accepted: 28,572,320
exchange sequenced: 28,572,320
overload rejects: 0
replay errors: 0
account domain errors: 0
account failed batches: 0
Kafka / ClickHouse trades: 213,410 / 213,410
account_reservations: 0
ledger_entries: 0
```

该轮 `result.reason=duration-complete`，不是完整 ITCH EOF。

## 仍未解决的问题

1. 5 分钟平均仍为 `94.8K cmd/s`，只进入 `100K` 区间，尚未稳定高于
   `100K cmd/s`。
2. p99 仍为秒级。Profile 显示 Account WAL 与 Command WAL 仍顺序
   `fdatasync`，当前 QEMU 虚拟盘偶发数秒 I/O 尾延迟。
3. 全速预分区 reader 会打满 replay queue，open-loop 过载使尾延迟不可控。
4. Clearing 追不上全速 terminal event 写入时，
   `outbox_backlog_records` 仍会持续增长；Kafka cursor 与 ClickHouse 可以追平，
   但默认 clearing cursor 会成为 WAL 截断慢消费者。
5. 要稳定达到第二梯队 `100K+` 与 `5–15ms p99`，仍需第二梯队核心项：
   单一权威 Command WAL、Account WAL 去重/合并，以及 MySQL 完全退出成交主路径。

## Profile

```text
docs/testing/2026-12-10-second-tier-throughput/profiles/exchange-before-clearing-batch.pprof
docs/testing/2026-12-10-second-tier-throughput/profiles/exchange-under-load-default.pprof
docs/testing/2026-12-10-second-tier-throughput/profiles/replay-planner-optimized.pprof
```
