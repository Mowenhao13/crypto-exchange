# Unified Authoritative Command WAL

## 目标

撮合热路径只保留一套权威持久化日志：

```text
Gateway
  -> Sequencer
  -> one Command+Reservation transaction record
  -> one covering fdatasync
  -> deterministic Account + Orderbook state machine
```

Account WAL 不再记录订单预留、撤单释放和成交结算。它只保留账户创建、充值、
提现等非撮合账户操作。关于将非撮合账户操作物理合并入 Command WAL 的线性一致性评估，以及低速率回放 `p99` 诊断方案，见 `docs/architecture/storage/unified-wal-merge-and-lowrate-p99-diagnosis.md`。

## Transaction Record

`internal/persistence/command.Transaction` 是命令 WAL 的最小事务单元：

```text
Command
  Kind / Market / OrderID / UserID / Size / Price / Timestamp
  scale metadata
ReservationEffect (optional)
  ReservationID / UserID / Currency / Amount / CreatedAt
```

成交结算不预写结果，而是在确定性状态机应用 Command 后由 TradeEvent 推导：

```text
prepare reservation
  -> apply command to orderbook
  -> derive trades
  -> settle trades
  -> release remaining terminal reservation
```

这样 WAL 不依赖撮合后的临时结果，也能在恢复时得到逐字节一致的交易结果。
一个 WAL commit group 中的多个 transaction records 共用一次覆盖它们的
`fdatasync`。

## 状态机

`sequencer.Market` 仍是单写执行单元。启用
`EXCHANGE_UNIFIED_COMMAND_WAL=true` 后，每个 market worker 执行：

1. 按 command WAL index 进入全局 Account transaction gate；
2. 应用 ReservationEffect；
3. 应用 Command 到 Orderbook；
4. 从 TradeEvent 推导 settlement；
5. 释放终态订单剩余冻结；
6. 提交 Account command index，并完成调用方响应。

Account 和 Orderbook 的错误都不会产生“订单已撮合但账户未更新”的正常路径。
基础设施错误会终止 Sequencer，避免继续接受无法恢复的流量。

## Recovery

Account snapshot 增加 `CommandIndex`：

```text
Account MemoryState
  + account WAL index
  + unified command index
```

分片快照器捕获顺序：

1. `Sequencer.Barrier`；
2. 写所有 shard orderbook bundles；
3. 捕获 Account MemoryState 与当前 unified command index；
4. 验证 Account command index 不低于 orderbook 最小 WAL index；
5. 截断已被所有状态覆盖的 command WAL。

恢复时：

```text
orderbook snapshot index <= account snapshot command index
  -> WAL <= account index only replay orderbooks
  -> WAL > account index replay Account + Orderbook together
```

这允许 account snapshot 比各 market snapshot 更新，同时保证不会重复应用
reservation 或 settlement。

## Clearing

Unified 模式仍消费 outbox，但不重复执行账户结算：

```text
matching state machine: authoritative Account settlement
outbox router -> Clearing consumer: cursor/ACK only
outbox router -> Kafka -> ClickHouse: trade history
```

`SkipAccountEffects=true` 防止 Clearing 重复扣减余额或释放 reservation。

## 配置

```text
EXCHANGE_UNIFIED_COMMAND_WAL=true
EXCHANGE_ACCOUNT_DURABLE_ENABLED=true
EXCHANGE_ACCOUNT_COMPACT_BALANCE_PROJECTION=true
```

`EXCHANGE_SHADOW_SNAPSHOT=true` 与 unified 模式不兼容；启动会直接拒绝。

## 监控

新增：

```text
crypto_exchange_account_unified_command_index
```

原有 Account WAL 指标仍保留，但在 unified 模式中只反映非撮合账户操作。
持续吞吐应对照：

```text
crypto_exchange_wal_durable_index
crypto_exchange_account_unified_command_index
crypto_exchange_outbox_backlog_records
```

三者应持续前进；若 unified index 停滞，优先检查 Account mutation 域错误或
snapshot/WAL base 对齐。
