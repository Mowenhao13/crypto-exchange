# Unified Authoritative Command WAL

## 当前实现状态

截至 2026-12-11，阶段 2 物理合并已完成：

- `EnsureAccount` / `EnsureAccounts` / `CreditDeposit` /
  `ReserveWithdrawal` / `SettleWithdrawal` / `ReleaseWithdrawal` 均以
  account-only transaction 写入 Command WAL；
- account-only transaction 与撮合 transaction 共用唯一单调递增 WAL index；
- 启动恢复按同一 WAL 顺序先应用资金原语、再应用依赖这些资金的撮合命令；
- 启动完成后生成一次对齐 Account snapshot；
- 资金重试协程只在 Unified Account submitter 安装完成后启动。

独立 Account WAL writer、WAL follower、projection cursor、
`EXCHANGE_UNIFIED_COMMAND_WAL` 和 `EXCHANGE_ACCOUNT_DURABLE_ENABLED` 已删除。
旧安装中的 `data/account/wal` 只在启动时执行一次只读迁移，随后改名为
`wal.migrated[.N]`。

## 目标

所有账户与撮合状态变更只保留一套权威持久化日志：

```text
Gateway
  -> Sequencer
  -> one Command/Account transaction record
  -> one covering fdatasync
  -> deterministic Account + Orderbook state machine
```

订单预留、撤单释放、成交结算以及账户创建、充值、提现不再形成第二套物理
写入顺序。物理合并的线性一致性反例、迁移步骤和低速率回放 `p99` 诊断见
`docs/architecture/storage/unified-wal-merge-and-lowrate-p99-diagnosis.md`。

## Transaction Record

`internal/persistence/command.Transaction` 是命令 WAL 的最小事务单元：

```text
Command
  Kind / Market / OrderID / UserID / Size / Price / Timestamp
  scale metadata
ReservationEffect (optional)
  ReservationID / UserID / Currency / Amount / CreatedAt
AccountEffects (optional, account-only)
  JSON []account.Mutation, exactly one mutation
```

`ReservationEffect` 与 `AccountEffects` 不得出现在同一条 transaction 中。
前者表示“撮合命令 + 下单预留”，后者表示“无订单簿副作用的账户原语”。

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

`sequencer.Market` 仍是单市场写执行单元。撮合 transaction 由对应 market
worker 执行：

1. 按 command WAL index 进入全局 Account transaction gate；
2. 应用 ReservationEffect；
3. 应用 Command 到 Orderbook；
4. 从 TradeEvent 推导 settlement；
5. 释放终态订单剩余冻结；
6. 提交 Account command index，并完成调用方响应。

account-only transaction 不进入任何 market worker。Command WAL `fdatasync`
完成后，由 Sequencer 在当前 WAL 提交批次中同步推进全局 Account gate：

1. 等待前一个 WAL index 完成；
2. 解码并校验唯一 Account mutation；
3. 确定性应用 Mutation；
4. 提交 Account command index；
5. 返回账户 API 结果，之后才继续派发后续 WAL index。

Account 和 Orderbook 的错误都不会产生“订单已撮合但账户未更新”的正常路径。
基础设施错误会终止 Sequencer，避免继续接受无法恢复的流量。

## Recovery

Account snapshot 增加 `CommandIndex`：

```text
Account MemoryState
  + unified CommandIndex
  + ChangeVersion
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

启动时若检测到历史 Account WAL，先将其 tail 迁入 snapshot version 2，再以
Unified Command Index 为基线恢复唯一 Command WAL。

## Clearing

Outbox 仅保存成交事件，用于 Kafka / ClickHouse 历史流水：

```text
matching state machine: authoritative Account settlement
outbox router -> Kafka -> ClickHouse: trade history
```

运行时不再启动独立 Clearing consumer，也不持久化终态 OrderState 事件。

## 配置

Unified 模式没有关闭开关。账户快照和余额投影配置见
`docs/architecture/storage/account-durable-memory.md`。

`EXCHANGE_SHADOW_SNAPSHOT=true` 已退役；启动会直接拒绝。

## 监控

核心指标：

```text
crypto_exchange_account_unified_command_index
```

`crypto_exchange_account_durable_index` 保留为兼容别名，值等于 Unified
Command Index。持续吞吐应对照：

```text
crypto_exchange_wal_durable_index
crypto_exchange_account_unified_command_index
crypto_exchange_outbox_backlog_records
```

Command WAL、Unified Account index 与 Outbox 应持续前进。若 unified index
停滞，优先检查 Account mutation 域错误或 snapshot/WAL base 对齐。
