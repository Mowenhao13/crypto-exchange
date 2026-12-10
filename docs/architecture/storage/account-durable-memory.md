# Durable In-Memory Account State

> 撮合热路径已支持统一权威 Command WAL。启用
> `EXCHANGE_UNIFIED_COMMAND_WAL=true` 后，订单 reservation、撤单释放和成交
> settlement 不再写 account WAL，而由 Command WAL 驱动的确定性 Account +
> Orderbook 状态机执行。详见
> `docs/architecture/storage/unified-command-wal.md` 及物理合并与低速率 `p99` 诊断方案
> `docs/architecture/storage/unified-wal-merge-and-lowrate-p99-diagnosis.md`。

## 目标

P2 将资金冻结、释放和成交结算从同步 MySQL 路径移出，同时保留崩溃恢复能力：

```text
Gateway
  -> durable account writer
  -> account WAL fdatasync
  -> MemoryStore apply
  -> account WAL follower
  -> batched MySQL projection
```

MySQL commit 不再定义 reservation 的线性化点。线性化点移动到 account
single-writer 对内存状态的成功 apply；account WAL 在 apply 前已经 durable。

## Account WAL

`internal/account/durable` 将账户 mutation 编码为有序 WAL record：

- EnsureAccount / EnsureAccounts
- CreditDeposit
- Reserve / ReserveBatch
- ReleaseReservation / ReleaseReservations
- SettleReservation / SettleTrades
- Withdrawal settle/release

多个并发调用先进入有界 writer queue，由单个 writer 合并为一个 WAL batch。
`AppendBatch` 完成 `fdatasync` 后，writer 才按输入顺序修改 `MemoryStore`。

业务错误是确定性的，因此 WAL 同时记录失败 intent；恢复和 projection replay
会得到相同的业务结果。基础设施错误不会 apply 到内存。

## Snapshot 与恢复

`MemoryStore` 的热状态 snapshot 包含：

- 余额；
- 活跃 reservation；
- settlement 和 operation 幂等状态；
- 最近成交结算引用；
- WAL index。

ledger 不保存在内存热状态中，查询由 MySQL projection 提供，避免 8 小时运行中
ledger 数组无限增长。

启动顺序：

1. 加载最新 account snapshot 的 `.prev` fallback；
2. 打开 account WAL；
3. replay snapshot 之后的 mutation；
4. 从 `projection.cursor` 启动独立 WAL follower；
5. 恢复 MySQL projection。

默认每 30 分钟生成 snapshot。snapshot 使用临时文件、`fsync`、原子 rename 和
目录 `fsync` 发布。

## Projection

projection follower 一次读取多条 WAL record，默认最多 32 条，然后通过
`ApplyMutations` 在 MySQL 的单事务中按顺序应用：

```text
WAL records
  -> decode ordered mutations
  -> MySQL transaction
  -> apply each mutation in order
  -> persist projection cursor
```

普通 mutation 在任何写操作前完成校验，因此不需要 savepoint。
`SettleTrades` 可能部分应用后才遇到业务错误，因此单独使用 MySQL savepoint
回滚整个 mutation。

## Backpressure

projection lag 使用容量水位与可选快速拒绝：

```text
high watermark = 1024 WAL records
low watermark  = 960 WAL records
```

达到高水位后，`Reserve` / `ReserveBatch` 默认等待 projection 回落到 high
watermark 以下。开环 soak 可设置
`EXCHANGE_ACCOUNT_PROJECTION_REJECT_OVERLOAD=true`，立即返回可重试 overload；
replay 在本地按原序退避重试，避免把 Exchange UDS p99 拉到 deadline。完成类
account mutation 不经过该水位检查，防止撮合后的解冻/结算被二次冻结。

到 snapshot 时间点时，writer 捕获当前 account state，并设置一次性 snapshot
barrier。新 mutation 等待 projection 追到 snapshot index，随后 cursor 持久化并
截断已经覆盖的 account WAL。这样 account WAL 不会在整个 8 小时窗口内无界增长。

## 环境变量

```text
EXCHANGE_ACCOUNT_DURABLE_ENABLED=true
EXCHANGE_ACCOUNT_DURABLE_QUEUE_DEPTH=65536
EXCHANGE_ACCOUNT_DURABLE_BATCH_SIZE=64
EXCHANGE_ACCOUNT_DURABLE_BATCH_DELAY=250us
EXCHANGE_ACCOUNT_SNAPSHOT_INTERVAL=30m
EXCHANGE_ACCOUNT_PROJECTION_CURSOR_INTERVAL=1s
EXCHANGE_ACCOUNT_PROJECTION_BATCH_SIZE=32
EXCHANGE_ACCOUNT_PROJECTION_MAX_LAG=1024
EXCHANGE_ACCOUNT_PROJECTION_LOW_WATERMARK=960
EXCHANGE_ACCOUNT_PROJECTION_REJECT_OVERLOAD=true
EXCHANGE_ACCOUNT_PROJECTION_DRAIN_TIMEOUT=30s
EXCHANGE_ACCOUNT_SNAPSHOT_PROJECTION_TIMEOUT=30s
EXCHANGE_ACCOUNT_WAL_APPEND_TIMEOUT=15s
EXCHANGE_ACCOUNT_WAL_SEGMENT_BYTES=67108864
```

## 监控指标

```text
crypto_exchange_account_durable_index
crypto_exchange_account_projection_index
crypto_exchange_account_projection_lag
crypto_exchange_account_snapshot_index
crypto_exchange_account_projection_errors_total
crypto_exchange_account_queue_depth
```

告警：

```text
CryptoExchangeAccountProjectionLagHigh
CryptoExchangeAccountProjectionErrors
```

## 当前边界

- 单进程仍只有一个 account writer；当前 soak 只有 1 个用户。
- MySQL projection 容量是持续过载时的最终瓶颈。
- 更进一步的吞吐需要按 `user_id` 分片 account writer，或将 MySQL 投影继续异步化。
- account snapshot 和 projection cursor 必须与同一个 MySQL projection 数据库配套使用。
- **投影背压修复已完成**（详见 `docs/architecture/market-data/projection-backpressure-p99-diagnosis.md`）：
  1. 只有 `Reserve` / `ReserveBatch` 准入路径执行 `waitProjectionLag`；解冻、结算和账户初始化直接持久化，不再二次冻结撮合后的完成路径；
  2. projection 推进改为关闭-重建广播 channel，一次推进唤醒全部等待者；
  3. projection 默认事务粒度从 128 降到 32，降低单次 MySQL 尾延迟；
  4. lightweight 模式已移除，统一使用 sharded Router / Outbox / Clearing / Kafka / Snapshot 全链路持久化。
