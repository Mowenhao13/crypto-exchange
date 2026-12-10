# 2026-12-10 Unified Command WAL 测试记录

实现说明：

```text
docs/architecture/storage/unified-command-wal.md
```

本轮验证目标：

- Command + ReservationEffect 写入同一笔 transaction record；
- 撮合热路径不再推进 Account WAL；
- Account 与 Orderbook 状态机按 WAL index 同步；
- 重启后 account snapshot command index 与 Command WAL 对齐。

## 运行目录

```text
/var/lib/crypto-exchange/secondtier-test/runs/20261210T100454Z
```

参数：

```text
EXCHANGE_UNIFIED_COMMAND_WAL=true
EXCHANGE_ACCOUNT_COMPACT_BALANCE_PROJECTION=true
EXCHANGE_SEQUENCER_MAX_BATCH=8192
EXCHANGE_SEQUENCER_MAX_BATCH_BYTES=4194304
EXCHANGE_ACCOUNT_DURABLE_BATCH_SIZE=2048
EXCHANGE_ACCOUNT_DURABLE_BATCH_DELAY=2ms
ITCH replay -duration=30s -loop=true
```

该轮是显式 `-loop=true` 的 30 秒有界压测，不是完整 ITCH EOF 单轮。

## 结果

```text
messages:                 1,894,432
commands:                 1,814,633
command attempts:         1,875,938
average command rate:     ~60.5K cmd/s
p50:                      265.02ms
p99:                      1.291s
replay errors:            0
Sequencer overloads:      0
```

日志边界验证：

```text
account_durable_index:       12,152 -> 12,152（撮合期间不变）
account_unified_command_index: 1,875,938
wal_durable_index:            1,875,938
wal_last_index:               1,875,938
outbox_backlog_records:       0
```

持久化一致性：

```text
Kafka published trades: 11,470
ClickHouse market_trades: 11,470
MySQL account_reservations: 0
MySQL ledger_entries: 0
```

同一状态重启后：

```text
account_unified_command_index: 1,875,938
wal_last_index:                1,875,938
market_active:                 0
```

## 结论

统一事务路径已完成基本验证：撮合期间 Account WAL 不再按订单增长，
Command WAL 是订单、资金预留和结算顺序的唯一权威来源。当前 30 秒短测的平均
吞吐约 `60.5K cmd/s`，主要成本来自全局 Account transaction gate 与每笔订单
账户状态更新；后续若需要重新冲击 `100K+`，应在保持单一权威 WAL 的前提下优化
账户状态机，而不是恢复第二套热路径 WAL。
