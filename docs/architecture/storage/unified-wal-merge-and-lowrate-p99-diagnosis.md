# 统一 WAL 物理合并评估与低速率 Replay `p99` 根因分析

- 分析日期：2026-12-10
- 目标工作树：`/home/halllo-max/.codex/worktrees/multi-symbol-nasdaq/crypto-exchange`（`HEAD=bcb71d6`）
- 采样运行目录：`/var/lib/crypto-exchange/nasdaq-multisymbol-soak/runs/20261210T110826Z`（`-speed 1`，已稳定运行 `4.8h / 17,250s`，零错误）
- 关联测试报告与标准 Profile：`docs/testing/2026-12-10-unified-wal-lowrate-p99/README.md`

---

## 实施进度（2026-12-11）

阶段 1 已完成并分步提交：

- `9636921`：Command WAL 增加版本化 account-only transaction 与 codec 约束；
- `72a0325`：Sequencer/Gateway 将账户原语接入统一 WAL，支持同序崩溃恢复；
- `7ae7351`：Exchange/Replay systemd unit 配置 `MemorySwapMax=0`，低速率
  `CommitDelay` 收紧到 `1ms`；
- `5297ffa`：资金重试协程等待 Unified Account submitter 安装后再启动。

新增回归覆盖：

- `CreditDeposit -> PlaceOrder` 重启后余额、冻结额与订单一致；
- `Trade -> ReserveWithdrawal -> SettleWithdrawal` 重启后按 Command WAL 顺序一致；
- 统一模式下账户原语不推进独立 Account WAL index；
- account-only infrastructure error 终止 Sequencer，domain error 只拒绝单笔事务。

阶段 2 已完成：

- `internal/account/durable` 改为 snapshot-backed MemoryStore + compact balance
  projection，不再创建或运行 Account WAL writer/follower；
- 旧 Account WAL 只在启动时读取一次并归档为 `wal.migrated[.N]`；
- `EXCHANGE_UNIFIED_COMMAND_WAL`、`EXCHANGE_ACCOUNT_DURABLE_ENABLED`、
  projection cursor/backpressure、异步 Clearing consumer 和 legacy runtime
  分支均已删除；
- Outbox 固定为 Trade-only，Command WAL 是账户与撮合的唯一权威顺序。

以下第二节保留分析时的历史现状，用于解释为什么必须迁移，不代表当前代码。

---

## 一、核心结论速览

### 1. Command WAL 与 Account WAL 是否需要物理合并？

**结论：必须物理合并，不要长期保留两份物理 WAL。**

当前 `EXCHANGE_UNIFIED_COMMAND_WAL=true` 仅完成了**撮合热路径的逻辑统一**（订单预留、撤单释放、成交结算写入 Command WAL，由单一确定性状态机推进 Account + Orderbook），但非撮合账户操作（`EnsureAccount`、`CreditDeposit`、`Withdrawal`）仍写入独立的 Account WAL。

在生产或任意真实资金流（充值/提现与下单并发交错）场景下，**两份物理 WAL 之间不存在全局全序（Total Order）**，这不只是代码整洁问题，而是**线性一致性与崩溃恢复正确性漏洞**。只有在纯单用户预充值 soak 中该漏洞才暂时未暴露。

### 2. 低速率 Replay（`20261210T110826Z`，`-speed 1`，`~1,107 cmd/s`）`p99` 仍达 `321 ~ 611 ms`（max `1.1s ~ 1.6s`）的真正根因

基于运行期 `app-cpu-480.pprof`、`app-heap-480.pprof`、Go `MemStats` / `PauseNs`、`iostat -xz` 与进程级 `/proc/<pid>/io` 实测数据，**不是 Go STW GC 停顿所致**（真实 STW `PauseNs`：`p50=0.28ms`、`p99=0.62ms`、`max=0.81ms`），而是以下四个已证实的叠加瓶颈：

| 优先级 | 已证实根因 | 实测证据 | 对 `p99` 的直接影响 |
|---|---|---|---|
| **P0-1** | **宿主机磁盘竞争 + Swap 枯竭** | 3 个 `kindnetd` 进程持续以 **`160.95 MB/s`** 读盘，导致 `/dev/sda` 物理读 **`91.4 ~ 94.6 MB/s`**（`811 ~ 854 r/s`）、**`558 ~ 910 flushes/s`**、`%util=39~56%`；同时 `Swap` 已用 **`3.9 / 4.0 GiB`（98.6%）** | 单块 QEMU 虚拟盘 I/O 队列排队 + 页缓存/Swap 抖动，直接把 `Command WAL` `fdatasync` 长尾拉到 **`300 ms ~ 1.6 s`** |
| **P0-2** | **Unified 模式下 32 分片 Outbox 仍持久化并消费无用终态撤单事件 + `writeCursor` 目录 fsync 风暴** | `clearing.Consumer.HandleBatch` 在 `SkipAccountEffects=true` 时直接 `return nil`（`consumer.go:93`），但 `runOutboxConsumer` 仍把全部终态 `OrderState`（~500/s，占 Outbox 写入的 **~98.5%**）逐条 `fdatasync` 落盘到 32 个分片 Outbox；32 个 Clearing + 32 个 Kafka Dispatcher 每 `250ms` 调用 `outbox.writeCursor` 执行 `temp+fsync+rename+dir fsync`（占 Exchange CPU **`8.03%`**） | 在仅 `1,107 cmd/s` 下制造了额外 **`450 ~ 800 flushes/s`** 和高频 ext4 `jbd2` 元数据日志屏障，严重阻塞 `Command WAL` 的 `fdatasync` |
| **P0-3** | **Outbox 两处未复用切片制造 `3.22 TB`（`95.36%`）堆分配炸弹** | `runOutboxConsumer`（`persistence.go:734`）每次循环 `make([]engine.Event, 0, batchSize)` 分配 `1.21 TB`（`49.17%`）；`outbox.readFollowerBatch`（`outbox.go`）每次读取 `make([]Record, 0, limit)` 分配 `1.13 TB`（`46.19%`）。仅 `1,107 cmd/s` 产生 **`~186 MB/s`** 垃圾分配 | 虽然 STW < `0.81 ms`，但消耗 **`13.32%` CPU 做后台并发标记 + `6.74%` 做 `memclr`**，将 `HeapSys` 推高到 `2.74 GiB`（`RSS=2.81 GiB`），并在分配突增期触发 **GC Mark Assist** 抖动 |
| **P1** | **低速率下的 `CommitDelay` 基准延迟与 30 分钟 Snapshot I/O 尖峰** | `p50 ≈ 8.9 ms`（其中 `CommitDelay=5ms` + `fdatasync` + UDS）；每 30 分钟 32 分片快照耗时 `2.915 s`（`snapshot_last_duration_seconds`） | `CommitDelay` 决定 `p50` 下界；30m 快照在共用虚拟盘上制造周期性 `p99` 毛刺 |

---

## 二、架构决策：Command WAL 与 Account WAL 必须物理合并

### 2.1 当前“逻辑统一、物理分离”的精确现状

在 `EXCHANGE_UNIFIED_COMMAND_WAL=true` 时（见 `docs/architecture/storage/unified-command-wal.md` 与 `source/backend-final/internal/gateway/http/sharded_persistence.go`）：

```text
撮合热路径 (Unified):
  Command + ReservationEffect -> Command WAL (1x fdatasync)
    -> Account + Orderbook 确定性状态机 (成交结算由 TradeEvent 推导)
    -> crypto_exchange_account_unified_command_index 持续增长 (19,092,211)

非撮合资金路径 (Legacy Account WAL):
  EnsureAccount / CreditDeposit / Withdrawal -> Account WAL (独立 fdatasync)
    -> Account MemoryStore
    -> crypto_exchange_account_durable_index 保持在初始化水位 (12,152)
```

### 2.2 为什么不能长期保持物理分离？（跨 WAL 线性一致性反例）

两份独立 WAL（Account WAL 记作 $A$，Command WAL 记作 $C$）之间没有共享的因果序号，恢复时无论先重放 $A$ 还是先重放 $C$，都会违反线性一致性（Linearizability）：

#### 反例 1：先充值、后下单（Deposit $\to$ PlaceOrder）
1. $t_1$：用户充值 `\$1,000`，写入 Account WAL 记录 $A_1$ 并返回成功。
2. $t_2$：用户立即下买单冻结 `\$1,000`，写入 Command WAL 记录 $C_1$ 并成交。
3. 进程在快照前崩溃。若恢复流程先重放 $C_1$ 再重放 $A_1$，$C_1$ 会因余额不足返回 `ErrInsufficientFunds`，已对外回报成交的订单在恢复后凭空消失。

#### 反例 2：先成交获利、后提现（Order/Trade $\to$ Withdrawal）
当前启动恢复顺序正是“先通过 `durable.Open` 重放全部 Account WAL，再通过 `recoverShardedBooks` 重放 Command WAL”：
1. $t_1$：用户初始余额 `\$0`，卖出 BTC 成交获得 `\$1,000`（记录在 Command WAL $C_1$）。
2. $t_2$：用户立即提现 `\$1,000`（记录在 Account WAL $A_2$），提现成功扣款。
3. 崩溃后重启：系统先重放 Account WAL 中的 $A_2$，此时 $C_1$ 尚未重放，账户余额为 `\$0`，$A_2$ 触发 `ErrInsufficientFunds`！若把 $A_2$ 当业务错误跳过，重放 $C_1$ 后用户白白多出 `\$1,000`（**资金凭空增发 / 双花**）。

#### 反例 3：先冻结、后提现竞争（PlaceOrder $\to$ Withdrawal）
1. $t_1$：用户余额 `\$1,000`，下限价买单冻结 `\$1,000`（Command WAL $C_1$），此时可用余额 `\$0`。
2. $t_2$：用户发起提现 `\$1,000`（Account WAL $A_2$），运行时正确拒绝。
3. 崩溃后若先重放全部 Account WAL，$A_2$ 会看到 `\$1,000` 可用余额而错误执行成功，随后重放 $C_1$ 失败，导致已入簿甚至已成交的订单状态与资金状态完全分裂。

#### 反例 4：双快照水位与运维复杂度
目前需要同时维护两套快照周期（`EXCHANGE_SNAPSHOT_INTERVAL` 与 `EXCHANGE_ACCOUNT_SNAPSHOT_INTERVAL`）、两套 WAL 截断水位（`account_durable_index` 与 `account_unified_command_index`），且不得不禁用 `EXCHANGE_SHADOW_SNAPSHOT=true`（`sharded_persistence.go:225`），并长期维护 `EXCHANGE_UNIFIED_COMMAND_WAL=false` 的双写分支代码。

### 2.3 目标架构：单一权威 Unified Command WAL

将全部账户状态变更收敛为 **Command WAL 中的强类型 Transaction Record**，彻底移除独立的物理 `Account WAL`：

```text
所有资金变更 (EnsureAccounts / CreditDeposit / ReserveWithdrawal / SettleWithdrawal / ReleaseWithdrawal)
所有撮合变更 (Place / Cancel / Replace + ReservationEffect)
  │
  ▼  有界 MPSC ringbuffer (internal/ringbuffer)
Sequencer (单一有序提交点 -> 单一单调递增 WALIndex)
  │
  ▼  Group Commit (1x fdatasync)
唯一权威 Unified Command WAL
  │
  ├──► 确定性 Account + Orderbook 状态机 (按 WALIndex 严格顺序生效)
  ├──► Compact Balance Projection (每 250ms 批量 UPSERT 脏余额到 MySQL，按需异步写流水)
  └──► Sharded Outbox (仅 EventKindTrade) -> Kafka -> ClickHouse
```

#### 2.3.1 Command WAL 扩展记录类型

在 `internal/persistence/command` 的 `Transaction`（或 `CommandKind`）中新增 5 类非撮合账户原语（无需触碰订单簿，由全局 Account gate 按 `WALIndex` 串行执行）：

| `CommandKind` | 携带载荷 | 状态机行为 |
|---|---|---|
| `KindEnsureAccounts` | `[]AccountSpec`（用户、币种、初始余额、幂等键） | 幂等创建账户 |
| `KindCreditDeposit` | `UserID, Currency, Amount, Reference` | 幂等增加可用余额 |
| `KindReserveWithdrawal` | `ReservationID, UserID, Currency, Amount, Reference` | 冻结提现资金 |
| `KindSettleWithdrawal` | `ReservationID, Reference` | 核销提现冻结 |
| `KindReleaseWithdrawal` | `ReservationID, Reference` | 释放失败提现冻结 |

> **性能评估**：充值、提现、建户流量通常不到撮合命令的 `0.1%`，合入 Command WAL 几乎零额外开销，且自动复用 Sequencer 的 Group Commit（无需为每次充值/提现额外维护第二套 `fdatasync` 管线）。

#### 2.3.2 统一快照与单遍崩溃恢复

1. **统一 Checkpoint**：`Sequencer.Barrier` 冻结在单一 `WALIndex = W`，落盘 `Orderbooks Snapshot Bundle (W)` 与 `Account MemoryState Snapshot (W)`，二者共享唯一水位 `W` 后即可截断 `WAL < W+1`；`Shadow Snapshot` 也可在统一水位下重新兼容。
2. **单遍确定性恢复**：
   - 加载最新一致快照（`WALIndex = W`）；
   - 从 `W + 1` 开始**单遍顺序扫描**唯一 Command WAL：遇到资金原语更新 Account，遇到撮合命令执行 `Reserve -> Match -> SettleTrades -> ReleaseRemaining`；
   - 不再存在“Account WAL 先重放还是 Command WAL 先重放”的顺序歧义。
3. **线性化点与 Porcupine 验证范围**：
   - **线性化点**：Command WAL `fdatasync` 完成且确定性状态机按 `WALIndex` 成功提交内存状态的那一刻。
   - **Porcupine 模型扩展**：将单品种/多品种撮合历史与并发 `CreditDeposit` / `ReserveWithdrawal` / `PlaceOrder` / `CancelOrder` 纳入同一 Porcupine 校验器，验证跨资金与撮合操作的全局线性一致性，以及注入崩溃恢复（Crash-Recovery）后的状态等价性。

#### 2.3.3 分阶段迁移策略

1. **阶段 1（兼容引入）**：扩展 `command.Transaction` 支持 5 类资金原语，Gateway 在统一模式下将 `EnsureAccounts` / `CreditDeposit` / `Withdrawal` 经 Sequencer 写入 Command WAL；启动恢复若检测到历史遗留的 `Account WAL` 非空，先做一次性离线/启动迁移快照，再切换到纯 Command WAL。
2. **阶段 2（清理双写）**：验证全链路集成测试、崩溃恢复测试与 Porcupine 校验通过后，移除 `internal/account/durable` 的物理 WAL 双写分支和 `EXCHANGE_UNIFIED_COMMAND_WAL=false` 遗留开关，保留 `MemoryStore` + `Compact Balance Projection`（MySQL 脏余额定时 UPSERT）。

---

## 三、低速率 Replay `20261210T110826Z` 的 `p99` 深度排查

### 3.1 运行观测概况（运行至 `4.8h / 17,250s`）

- **配置**：`-speed 1`、`-batch-size 128`、`-max-batch-commands 64`、`-batch-delay 10ms`、`-max-inflight-commands 4096`、`GOGC=200`、`GOMEMLIMIT=4GiB`、`EXCHANGE_UNIFIED_COMMAND_WAL=true`、`EXCHANGE_PERSISTENCE_SHARDS=32`、`EXCHANGE_ACCOUNT_COMPACT_BALANCE_PROJECTION=true`（`250ms`）。
- **稳定性与正确性**：已执行 `19,088,942` 条命令（仅 `34` 次 overload 重试，`0` 错误），Kafka 发布 `129,342` 笔成交（`0` 重试），`account_domain_errors=0`，`account_projection_lag=0`，`outbox_backlog=0`。
- **延迟分布（近 5 分钟 `100,184` 个 batch）**：
  - `<= 5 ms`：`6.28%`
  - `<= 10 ms`：`78.02%`（`p50 = 8.8 ~ 9.3 ms`）
  - `<= 25 ms`：`94.98%`
  - `<= 100 ms`：`96.81%`
  - `<= 250 ms`：`97.82%`
  - `<= 500 ms`：`99.17%`（各 30s 窗口 `p99 = 321 ~ 611 ms`）
  - `<= 1.0 s`：`99.86%`
  - `<= 2.5 s`：`100.00%`（窗口峰值 `max = 499 ~ 1,638 ms`）

可以看到延迟呈现典型的**“主体正常、约 3% 长尾尖峰”**形态：95% 的批次在 `25 ms` 内完成，但最慢的 `1% ~ 3%` 批次被拖慢到 `250 ms ~ 1.6 s`。

### 3.2 根因 1（P0）：宿主机磁盘被后台 `kindnetd` 打满读带宽 + Swap 耗尽

在仅 `1,107 cmd/s` 的低速率下，现场采样 `iostat -xz 2 3` 显示系统盘 `/dev/sda` 处于异常高负载：

| 指标 | 采样窗口 1 | 采样窗口 2 | 说明 |
|---|---:|---:|---|
| `r/s` / `rMB/s` | `811/s` / `91.4 MB/s` | `854/s` / `94.6 MB/s` | 存在巨量持续读盘（Exchange 读盘为 `0 MB/s`） |
| `w/s` / `wMB/s` | `1,708/s` / `22.0 MB/s` | `3,062/s` / `49.8 MB/s` | 高频小块写 |
| **`f/s`（磁盘 flush/s）** | **`558/s`** | **`910/s`** | 远超 Command WAL 自身的 `~89 flushes/s` |
| `aqu-sz` / `%util` | `2.67` / `39.0%` | `3.91` / `56.4%` | QEMU 虚拟盘 I/O 队列持续排队 |

进一步用 5 秒窗口扫描全机 `/proc/<pid>/io` 定位磁盘元凶：

| 进程 | PID | 实测读速率 | 实测写速率 | 结论 |
|---|---|---:|---:|---|
| **`kindnetd` (3 实例)** | `3380981`, `3380893`, `3379987` | **`160.95 MB/s`** (`46.4 + 69.9 + 44.7`) | `0 MB/s` | **Kubernetes `kind` 后台容器在持续狂读宿主机磁盘！** |
| `crypto-exchange` | `4116208` | `0.00 MB/s` | `4.48 MB/s` | 吞吐很小，但 `fdatasync` 频率极高 |
| `clickhouse-server` | — | `0.00 MB/s` | `3.69 MB/s` | 与 WAL 共用同一 `/dev/sda2` |
| `mysqld` | — | `0.00 MB/s` | `1.01 MB/s` | 与 WAL 共用同一 `/dev/sda2` |

同时 `free -h` 显示宿主机内存紧张且 **Swap 几乎耗尽**：
- `Mem: 62 GiB total, 36 GiB used, 1.2 GiB free, 25 GiB buff/cache`
- **`Swap: 4.0 GiB total, 3.9 GiB used, 55 MiB free`（98.6% 已满）**

**因果机制**：在虚拟机单块 `/dev/sda2`（ext4）上，当 `kindnetd` 以 `~95 MB/s` 物理读盘、同时又有 `558 ~ 910 次/秒` 磁盘 flush 与 MySQL/ClickHouse/Kafka 写入竞争同一设备队列时，任何一次 ext4 `jbd2` 日志提交或 QEMU 宿主机缓存回刷，都会让 `Command WAL` 的 `fdatasync` 阻塞 `300 ms ~ 1.6 s`，直接打穿 Replay 侧的 `p99`。

### 3.3 根因 2（P0）：Unified 模式下 32 分片 Outbox 的无效落盘与 `writeCursor` 元数据屏障风暴

算一笔 `fdatasync` 账：
- **Command WAL 本身**：`1,531,476` 批次 / `17,250 s` = **`88.8 flushes/s`**（每批平均 `12.5` 条命令）。
- **那么额外 `450 ~ 800 flushes/s` 从哪来？** 源码审计发现三个叠加浪费：

1. **Unified 模式下仍在把全部终态 `OrderState` 写入 32 分片 Outbox**：
   - `sharded_persistence.go:487` 在 `unifiedCommandWAL=true` 时设置了 `clearingOptions.SkipAccountEffects = true`。
   - `internal/clearing/consumer.go:92-95` 中 `HandleBatch` 在 `SkipAccountEffects == true` 时**直接 `return nil`**（完全是空转！）。
   - `kafka.Dispatcher` 只发布 `EventKindTrade`，会直接跳过 `EventKindOrderState`。
   - `marketData` 与 `privateData` 直接消费 `eventrouter` 的内存队列，不读 Outbox。
   - **然而** `runOutboxConsumer`（`persistence.go:714-781`）仍通过 `persistOutboxEvent` 将所有 `OrderStatusCanceled / Filled / Expired / Rejected` 写入 32 个分片 Outbox！在 `-speed 1` 下，撤单/成交终态事件约 **`500 条/s`**，而真实成交仅 **`7.5 笔/s`**——**Outbox 98.5% 的磁盘写入没有任何消费者需要！**
2. **`runOutboxConsumer` 缺少低速率微批合并（Coalesce）**：
   - `persistence.go:730-751` 在 `queue.Next` 唤醒后立刻 `TryNext` 排空并调用 `marketOutbox.AppendBatch(batch)`。
   - 低速率下每个分片平均每秒仅约 `15` 个终态事件（每 `65ms` 1 条），几乎每次唤醒 `len(batch) == 1`，导致 **每 1 条无用撤单事件触发 1 次 `outbox WAL fdatasync`**！
3. **`outbox.writeCursor` 的 `fsync + rename + dir fsync` 制造全局 ext4 元数据停顿**：
   - `internal/persistence/outbox/outbox.go:780-839` 每次持久化游标都会执行：
     `MkdirAll -> OpenFile(.tmp) -> Write(12B) -> file.Sync() -> Close -> os.Rename -> Open(dir) -> dir.Sync()`。
   - 一次游标更新触发 **2 次完整 `fsync`（含目录 `fsync`）+ 1 次元数据 rename**。
   - 32 分片 × 2 游标（Clearing 默认游标 + Kafka 命名游标）每 `250ms` 触发一次，最高产生 **`256 次/s`** 元数据 `fsync`，在 `app-cpu-480.pprof` 中独占 Exchange **`8.03%`** CPU！
   - 更致命的是，在 ext4 上调用 `syncDirectory` 会强制提交全局 `jbd2/sda2-8` 日志事务，导致同一文件系统上的 `Command WAL` `fdatasync` 被连带阻塞。

### 3.4 根因 3（P0）：`3.22 TB` 堆分配炸弹与 GC 误判澄清

#### 澄清：不是 Go STW 停顿导致 `p99=500ms`
直接读取运行中 Exchange 进程 `runtime.MemStats`（最近 256 次 GC）：
- `NumGC = 1,959`（4.8 小时内平均每 `8.8 秒` 触发 1 次 GC），`GCCPUFraction = 0.0011`
- **STW `PauseNs`**：`p50 = 0.28 ms`、`p90 = 0.44 ms`、`p99 = 0.62 ms`、`max = 0.81 ms`
- 因此 **STW GC 停顿本身不到 `1 ms`**，不是 `321 ~ 611 ms` 尾延迟的直接主体。

#### 但发现一个被掩盖的 `3.22 TB` 堆分配炸弹（`95.36%` 的全部堆分配！）
在 `app-heap-480.pprof`（`2.46 TB` cumulative `alloc_space`；运行至 `4.8h` 实时 `TotalAlloc = 3.22 TB`，即在仅 `1,107 cmd/s` 下以 **`~186 MB/s`** 疯狂分配垃圾对象）中，**仅两行代码就占了 `95.36%` 的总分配量**：

| 函数与位置 | `alloc_space` 占比 | 4h 累计分配 | 问题代码 |
|---|---:|---:|---|
| `internal/gateway/http.runOutboxConsumer`（`persistence.go:734`） | **`49.17%`** | **`1.21 TB`** | 在 `for` 循环内部每次唤醒执行 `batch := make([]engine.Event, 0, batchSize)`（`batchSize=1024`，每次即使只有 1 条事件也分配 **`~286 KB`** 零化内存） |
| `internal/persistence/outbox.(*Outbox).readFollowerBatch`（`outbox.go`） | **`46.19%`** | **`1.13 TB`** | 每次 follower 读盘执行 `records := make([]Record, 0, limit)`（`limit=1024`，即使只有 1 条记录也分配 **`~286 KB`** 零化内存） |
| 其余整个 Exchange（撮合、账户、UDS、WAL、行情） | `4.64%` | `0.12 TB` | 极其干净 |

**后果**：这两处无效分配导致 `app-cpu-480.pprof` 中 **`13.32%`** CPU 消耗在 `runtime.gcBgMarkWorker`、**`6.74%`** 消耗在 `runtime.memclrNoHeapPointers`，并将 `HeapSys` 撑大至 `2.74 GiB`（`HeapAlloc=1.15 GiB`，驻留堆碎片率 `57.1%`，进程 `RSS=2.81 GiB`）。在高分配速率突增瞬间，Go 调度器会强制请求 goroutine 执行 **GC Mark Assist**，与磁盘长尾叠加放大尾延迟；未来切到 `100K+ cmd/s` 时，这两行代码将立刻成为决定性 CPU/GC 瓶颈。

### 3.5 根因 4（P1）：低速率 `CommitDelay` 与 30 分钟快照尖峰

1. **`Sequencer.CommitDelay` 决定 `p50` 下界**：低速率下批次填不满 `batchSize`，必须等满 `CommitDelay`（默认 `5ms`）才落盘；加上 `~2ms` `fdatasync` 与 UDS 往返，形成当前 `p50 ≈ 8.9 ms`（属于预期值，不是 `p99` 异常的原因）。
2. **30 分钟全分片快照尖峰**：`crypto_exchange_snapshot_last_duration_seconds = 2.915 s`。快照期间会执行 `Sequencer.Barrier` 并在同一块 `/dev/sda2` 上刷写 32 份分片 bundle + Account 快照，制造每 30 分钟一次的秒级尖峰。

---

## 四、分层修复方案

### 4.1 立即收益（代码侧 P0 修复，预期消除 95% 堆分配与 ~80% Exchange 侧无效刷盘）

#### 修复 1：复用 `runOutboxConsumer` 与 `outbox.readFollowerBatch` 切片缓冲区（零分配）
- **`source/backend-final/internal/gateway/http/persistence.go:729-762`**：
  - 将 `batch := make([]engine.Event, 0, batchSize)` 提到 `for` 循环外部；
  - 每轮 `AppendBatch` 完成后执行 `clear(batch); batch = batch[:0]` 复用底层数组（同时清空引用字段避免对象滞留）。
- **`source/backend-final/internal/persistence/outbox/outbox.go`**：
  - `readFollowerBatch` 改为按需计算 `want := min(limit, int(durable-start+1))`，并允许调用方（`RunBatch` / `kafka.Dispatcher`）传入复用的 `dst []Record` 缓冲切片。
- **预期效果**：总堆分配速率从 **`~186 MB/s` 骤降至 `< 10 MB/s`（下降 ~95%）**，GC 频率从每 `8.8s` 一次降至分钟级，消除 `13.3%` GC mark CPU + `6.7%` `memclr` CPU 与 `2.74 GiB` 堆膨胀。

#### 修复 2：Unified 模式下 Outbox 切换为“仅成交事件（Trade-Only）”并关闭空转的 `clearing.Consumer`
- 在 `EXCHANGE_UNIFIED_COMMAND_WAL=true` 时（`sharded_persistence.go:468-505`）：
  1. `persistOutboxEvent` 仅放行 `engine.EventKindTrade`（跳过所有 `OrderState` 终态事件，因为账户释放已在 Unified 状态机内完成，且 `clearing.Consumer` 为空操作）；
  2. 不再启动 32 个仅做 `return nil` + 刷游标的 `clearing.Consumer` goroutine，也不再维护默认 clearing cursor（`TruncateConsumed` 仅依赖 `kafka-trade-events-*` 命名游标）；
  3. 在 `runOutboxConsumer` 中增加可配置微批聚合窗口 `EXCHANGE_OUTBOX_BATCH_DELAY`（默认 `2ms ~ 5ms`），避免低速率单笔成交逐条刷盘。
- **预期效果**：在 `-speed 1` 下，32 分片 Outbox 写入量减少 **~98.5%**（从 ~500 events/s 降至 ~7.5 trades/s），Outbox 相关 `fdatasync` 从 `~450+/s` 骤降至 **`< 10/s`**！

#### 修复 3：重写 `outbox.writeCursor`，消除 `rename + dir fsync` 元数据风暴
- **`source/backend-final/internal/persistence/outbox/outbox.go:780-839`**：
  - 将游标文件改为固定大小预分配双槽位文件（2 × 16 字节或 2 × 4096 字节对齐，含 `generation + index + crc32`），启动时打开并保持文件描述符常驻；
  - 更新游标时交替 `Pwrite` 写入非活跃槽位并仅执行 `fdatasync(fd)`（**零 `open`、零 `rename`、零 `syncDirectory`**），彻底消灭 ext4 `jbd2` 目录元数据屏障；
  - 将异步游标刷盘间隔 `defaultCursorPersistInterval` 从 `250ms` 放宽至 `1s`（Kafka 消费端与 ClickHouse 写入均为至少一次 + 幂等去重，容忍 1s 崩溃重放窗口）。

#### 修复 4：清理或隔离宿主机 I/O 噪声与 Swap（环境侧 P0）
1. **停止或迁出测试机的 `kind` / `kindnetd` 集群**：当前 3 个 `kindnetd` 进程空耗 `161 MB/s` 读带宽是压测失真的最大外部干扰源。
2. **清理并限制 Swap 抖动**：压测环境释放宿主机内存压力（当前 Swap 98.6% 满），为 `crypto-exchange.service` 配置 `MemorySwapMax=0`（避免撮合进程或页缓存被换出）。
3. **物理盘隔离（尤其迁移至 16 核物理机后）**：
   - 将 `Command WAL` 目录独立挂载到低延迟 NVMe（ext4 `noatime,nodiratime` 或 XFS，开启 `fdatasync` 且避免与 ClickHouse/MySQL/Docker 共享同一队列）；
   - 将 `Outbox`、快照目录与数据库数据盘分离；
   - `Sequencer.CommitDelay` 按场景区分：低延迟场景可设为 `250us ~ 1ms`（将 `p50` 从 `8.9ms` 降至 `1 ~ 3ms`），高吞吐压测场景设为 `1ms ~ 2ms`。

### 4.2 架构侧 P1：实施 Command WAL 与 Account WAL 物理合并

按第二节 2.3 方案实施：
1. 扩展 `internal/persistence/command` 事务类型，纳入 `EnsureAccounts / CreditDeposit / ReserveWithdrawal / SettleWithdrawal / ReleaseWithdrawal`；
2. Gateway 资金接口统一经有界 MPSC `internal/ringbuffer` 提交至 `Sequencer`；
3. 统一快照器按单一 `WALIndex` 生成对齐的 Orderbook + Account Checkpoint，并恢复对 `Shadow Snapshot`（独立快照进程/离线刷盘）的兼容，从而同时消除 30 分钟内联快照 `2.915s` 的主进程停顿；
4. 移除 `internal/account/durable` 物理 WAL 双写路径与 `EXCHANGE_UNIFIED_COMMAND_WAL=false` 遗留开关。

---

## 五、验证与回归计划（遵循 `AGENTS.md`）

按顺序执行并记录每次测试日志、性能指标与标准 `.pprof`：

1. **并发竞态与单测**：
   ```bash
   go test -race ./...
   ```
2. **微基准对比（修改前后记录吞吐、p50/p99、`allocs/op`、`B/op` 与 CPU/Heap profile）**：
   - `runOutboxConsumer` 与 `outbox.readFollowerBatch` 复用缓冲前后基准；
   - `outbox.writeCursor` 双槽位 `pwrite+fdatasync` vs `rename+dir fsync` 基准；
   - Unified Command WAL 单遍恢复与跨资金/撮合交错恢复单测。
3. **Porcupine 线性一致性验证**：
   - 新增并发交错用例：`CreditDeposit` / `PlaceOrder` / `CancelOrder` / `ReserveWithdrawal` + 随机崩溃恢复重放，通过 Porcupine 验证全局线性一致性。
4. **低速率（`-speed 1`）与高速率复测验收目标**：
   - 清理 `kindnetd` 干扰并合入 P0 修复后，`-speed 1` 验收目标：
     - `TotalAlloc` 速率 `< 15 MB/s`（当前 `186 MB/s`）；
     - 磁盘 `f/s` 从 `558 ~ 910/s` 降至 `< 120/s`；
     - 提交延迟 `p50 < 3 ms`（调低 `CommitDelay` 后）、**`p99 < 20 ~ 30 ms`**（当前 `321 ~ 611 ms`）、`max < 150 ms`；
     - `0` 业务错误、`0` Kafka 重试、三方成交数严格一致。
