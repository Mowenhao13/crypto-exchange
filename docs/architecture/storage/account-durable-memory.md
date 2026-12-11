# Snapshot-Backed Unified Account State

## 目标

账户状态只保留一个权威写入顺序：

```text
Gateway
  -> Unified Command WAL
  -> deterministic Account + Orderbook state machine
  -> periodic Account snapshot
  -> compact balance projection to MySQL
```

撮合、下单预留、撤单释放、成交结算、建户、充值和提现全部进入同一
Command WAL。运行时不再存在独立 Account WAL writer、Account WAL follower、
projection cursor 或 Clearing consumer。

## Store 职责

`internal/account/durable` 当前名称保留用于兼容 import 路径，但职责已经收敛为：

- `MemoryStore`：确定性账户状态；
- `UnifiedTransactionManager`：按 Command WAL index 串行推进；
- Account snapshot：保存余额、reservation、settlement、operation 幂等状态；
- Compact balance projection：每 `250ms` 批量 UPSERT 脏余额到 MySQL。

Command WAL `fdatasync` 是账户状态变更的持久化点；`ApplyUnifiedMutations` 成功后，
对应 WAL index 才允许继续推进。

## Bootstrap 与启动

`Open` 先加载最新 Account snapshot 及其 `.prev` fallback。为兼容旧安装，如果
`data/account/wal` 仍存在，会执行一次只读迁移：

1. 从 snapshot 水位之后重放 legacy Account WAL；
2. 写出 snapshot version 2；
3. 将旧目录改名为 `wal.migrated[.N]`；
4. 后续启动不再打开运行时 Account WAL。

Gateway recovery 完成后调用 `SealBootstrap`。此后所有账户写操作必须通过
`UnifiedMutationSubmitter` 进入 Command WAL；直接调用 Store mutation 会返回
`ErrUnifiedMutationRequired`。启动期预置账户或测试夹具在 seal 前仍可使用
bootstrap mutation。

## Snapshot 与恢复

Account snapshot 保存：

```text
MemoryState
CommandIndex
ChangeVersion
LegacyWALIndex
```

`CommandIndex` 是唯一运行时恢复水位。分片快照器执行：

1. `Sequencer.Barrier`；
2. 写各 shard orderbook bundles；
3. 捕获 Account MemoryState 和 Unified Command Index；
4. 验证 Account index 不低于所有 bundle 的最小 index；
5. 截断已被统一状态覆盖的 Command WAL。

崩溃恢复只扫描 Command WAL：

```text
index <= Account snapshot CommandIndex
  -> 只补 orderbook
index > Account snapshot CommandIndex
  -> 同时应用 Account 与对应 Orderbook
```

## Projection

账户状态机成功变更余额后会标记 dirty balance。Projector 获取当前 Unified
Command Index 与脏余额版本，在独立事务中批量 UPSERT，成功后仅确认该版本。
更晚 index 产生的余额变化仍保持 dirty，不会因为较早 projection 完成而被误确认。

Projection 不参与撮合准入，也不会反向阻塞 Command WAL。其失败只增加
`crypto_exchange_account_projection_errors_total` 并在下一周期重试。

## 环境变量

```text
EXCHANGE_ACCOUNT_SNAPSHOT_INTERVAL=30m
EXCHANGE_ACCOUNT_HISTORY_LIMIT=131072
EXCHANGE_ACCOUNT_BALANCE_PROJECTION_INTERVAL=100ms
EXCHANGE_ACCOUNT_PROJECTION_DRAIN_TIMEOUT=30s
EXCHANGE_ACCOUNT_WAL_SEGMENT_BYTES=67108864
```

`EXCHANGE_ACCOUNT_WAL_SEGMENT_BYTES` 仅用于打开并迁移旧 Account WAL。

已移除：

```text
EXCHANGE_ACCOUNT_DURABLE_ENABLED
EXCHANGE_UNIFIED_COMMAND_WAL
EXCHANGE_ACCOUNT_DURABLE_QUEUE_DEPTH
EXCHANGE_ACCOUNT_DURABLE_BATCH_SIZE
EXCHANGE_ACCOUNT_DURABLE_BATCH_DELAY
EXCHANGE_ACCOUNT_PROJECTION_CURSOR_INTERVAL
EXCHANGE_ACCOUNT_PROJECTION_BATCH_SIZE
EXCHANGE_ACCOUNT_PROJECTION_MAX_LAG
EXCHANGE_ACCOUNT_PROJECTION_LOW_WATERMARK
EXCHANGE_ACCOUNT_PROJECTION_REJECT_OVERLOAD
EXCHANGE_ACCOUNT_COMPACT_BALANCE_PROJECTION
EXCHANGE_ACCOUNT_SNAPSHOT_PROJECTION_TIMEOUT
EXCHANGE_ACCOUNT_WAL_APPEND_TIMEOUT
EXCHANGE_ASYNC_ACCOUNT_CLEARING
EXCHANGE_CLEARING_BATCH_SIZE
EXCHANGE_OUTBOX_PERSIST_NON_TERMINAL_ORDERS
```

## 监控指标

```text
crypto_exchange_account_unified_command_index
crypto_exchange_account_projection_index
crypto_exchange_account_projection_lag
crypto_exchange_account_snapshot_index
crypto_exchange_account_projection_errors_total
```

`crypto_exchange_account_durable_index` 为兼容别名，当前与
`account_unified_command_index` 相同。账户 queue、batch 系列指标已不再代表
Account WAL writer，生产排障应以 Unified command index 和 projection lag 为准。

## 当前边界

- 单进程仍只有一个 Account gate；跨市场撮合并行，账户状态全局有序。
- Compact projection 只维护余额热表，Account ledger 不通过该路径逐笔落 MySQL。
- 需要分片账户状态时，下一步必须按 User 或 Account partition 重新切分 Command
  WAL 和 settlement 边界。
