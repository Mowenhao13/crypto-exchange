# P2 异步投影背压导致 Submission Latency p99 回升至 2.4s 审查与修复方案

状态：已实施

本文记录在完成 `MemoryStore.SettleTrades` 零拷贝预校验、有界幂等历史、静态 CPU 分区重放（32 workers）及市场分层挂单上限（`BUILD_VERSION=9c220d8+market-outstanding-tiers-20261209`）之后，100000x 全标的重放中监控面板 `Submission Latency p99` 回升至 **`~2.44s`** 的审查结论与修复方案。

现场采样日志、200 ms 步长波形、Goroutine 栈与 MySQL 指标见：

```text
docs/testing/2026-12-09-projection-backpressure-p99/README.md
```

前序诊断与关联架构文档：

```text
docs/architecture/market-data/p2-soak-remaining-bottlenecks-diagnosis.md
docs/architecture/storage/account-durable-memory.md
docs/architecture/storage/sharded-full-persistence-design.md
```

---

## 一、现状结论：旧瓶颈已消除，当前是双峰锯齿背压

| 指标 | 上一轮（8h 退化期） | 本轮实时采样（`20261209T101334Z`） | 结论 |
| --- | ---: | ---: | --- |
| Account 单写者平均批耗时 | `226.6 ms` | **`3.20 ms`** | `snapshotLocked` 热点已彻底根除 |
| Exchange CPU / RSS | `2.49 核` / `3.33 GB` | **`0.60 核`** / **`1.39 GiB`** | CPU 与内存完全健康 |
| 活跃挂单 / 循环次数 | `511,125` / `0 loops` | **`64,121`** / **`4 loops`** | 分层挂单上限生效，单日文件已循环 4 轮 |
| 命令吞吐 | `423 cmd/s` | **`3,715 ~ 3,836 cmd/s`** | 恢复至 MySQL 投影稳态上限 |
| **`Batch p50`** | `752 ms` | **`23.8 ms`** | **54.6% 的批次在 `<= 25 ms` 内完成** |
| **`Batch p95 / p99`** | `3,702 / 4,154 ms` | **`2,079 / 2,444 ms`** | **极端双峰：约 40% 的批次在背压处被整批冻结 `0.5s ~ 2.5s`** |

### 关键现场证据

1. **全量 UDS 协程同时阻塞在 `waitProjectionLag`**
   - 采样时刻 `crypto_exchange_account_queue_depth = 0`、`crypto_exchange_sequencer_in_flight = 0`，`runWriter` 与 `Sequencer` 处于空闲状态；
   - 全部 `32` 个活跃 UDS worker 协程（100%）阻塞在 `internal/account/durable/store.go:686` 的 `waitProjectionLag`：
     - **24 个**停在 `AppendBatch -> ReleaseReservations -> submit -> waitProjectionLag`；
     - **8 个**停在 `AppendBatch -> ReserveBatch -> submit -> waitProjectionLag`；
   - 同期 `runProjector` 正在 `mysql.(*AccountBatchStore).ApplyMutations` 中执行单个 128 条 WAL mutation 的 MySQL 事务。

2. **5 分钟延迟分桶呈典型双峰分布**
   ```text
   <=   25 ms : 54.6%  （滞后未达水位时直通，p50 = 23.8 ms）
   25 ~ 500ms :  5.5%  （中间区间几乎为空）
   0.5 ~ 1.0s : 23.1%  （被冻结 1 个 MySQL 投影事务周期）
   1.0 ~ 2.5s : 16.4%  （被冻结 2 个 MySQL 投影事务周期 -> p95 = 2.08s, p99 = 2.44s）
   ```

3. **200 ms 步长实测锯齿波形**
   ```text
   19:49:11.457  durable=257786  proj=256750  lag=1036  queue=0  <- 全停
   19:49:12.139  durable=257902  proj=256878  lag=1024  queue=0  <- 0.68s 后 proj +128，瞬间 durable +116 再次撞墙
   19:49:13.501  durable=258037  proj=257006  lag=1031  queue=0  <- 1.36s 后 proj +128，瞬间 durable +135 再次撞墙
   19:49:14.189  durable=258046  proj=257134  lag=912   queue=3  <- 0.69s 后 proj +128，lag 短暂降至 912
   19:49:14.643  durable=258167  proj=257134  lag=1033  queue=0  <- <200ms 内 durable +121，再次全停
   19:49:15.099  durable=258299  proj=257262  lag=1037  queue=0  <- 0.91s 后 proj +128，瞬间 durable +132 再次全停
   ```

---

## 二、四个叠加根因

### 根因 1：单个 MySQL 投影事务粒度过大（`128` WAL records ≈ `1.12 s/tx`）

- `EXCHANGE_ACCOUNT_PROJECTION_BATCH_SIZE = 128`，实测投影速率约 **`114 WAL records/s`**（MySQL `Com_commit = 1.1/s`，`Questions = 1,095/s`）。
- 尽管 `AccountBatchStore.ApplyMutations`（`internal/storage/mysql/account_batch_store.go:405-433`）将 128 条 WAL mutation 放入同一个事务，但事务内部仍按顺序**逐条执行 128 次 `applyAccountMutationTx`**（每条执行 4~8 条 SQL，合计 ~1,000 条串行 SQL），单次事务耗时 **`0.68s ~ 1.36s`（均值 `1.12s`）**。
- 因此 `projectedIndex` 每 **`~1.12s`** 才阶跃一次 `+128`。在 `100000x` 开环供给下，内存 `runWriter`（`3.2 ms`/批）不到 `50 ms` 就将 128 条额度耗尽并把 `lag` 顶回 `1024 ~ 1037`，其余 ~95% 的时间所有 worker 都在等待下一次 MySQL 事务提交。

### 根因 2：`s.wake` 为单令牌 channel（buffer=1），导致跨周期饥饿（`2 × 1.12s ≈ 2.4s`）

`internal/account/durable/store.go:686-691` 与 `store.go:1035-1040`：

```go
func (s *Store) signalWake() {
    select {
    case s.wake <- struct{}{}:
    default:
    }
}
```

当 `runProjector` 完成一批投影（`lag` 从 `1036` 跌至 `908 <= 960`）并调用 `signalWake()` 时：

1. `s.wake` 只包含 **1 个令牌**，32 个阻塞协程中仅 **1 个**立刻被唤醒，其余 31 个继续休眠在 `time.After(10 * time.Millisecond)`；
2. 最先醒来的几个协程立刻向 `runWriter`（3.2 ms）连续提交新批次，在 `5 ~ 10 ms` 内就把 `lag` 从 `908` 重新推过 `960` 甚至 `1024`；
3. 其余协程 `10 ms` 定时到期醒来检查时，因其局部状态 `throttled == true` 且此时 `lag > 960`，会直接错过本次放行窗口、**被迫再睡整整一个 `~1.12s` 投影周期**，使长尾延迟直接翻倍至 **`2.2s ~ 2.44s`**。

### 根因 3：单个 `AppendBatch` 重复过闸 2~3 次，且在撮合完成后仍被限流

`internal/gateway/http/batch_ingest.go` 中一个 `AppendBatch` 依次同步调用：

1. `ReserveBatch`（撮合前）-> 经过 `waitProjectionLag`；
2. `Sequencer.SubmitBatch`（已落命令 WAL 并完成撮合）；
3. `ReleaseReservations`（撤单解冻，撮合后）-> **再次经过 `waitProjectionLag`**；
4. `SettleTrades`（成交结算，撮合后）-> **第三次经过 `waitProjectionLag`**。

现场 32 个阻塞协程中有 **24 个（75%）卡在 `ReleaseReservations`**。一个批次若在 `ReserveBatch` 撞墙一次（`~1.1s`）、在 `ReleaseReservations` 再撞墙一次（`~1.1s`），端到端耗时直接达到 `2.2s ~ 2.4s`。对已通过撮合的资金解冻和结算做背压阻塞既不能阻挡新请求进入，反而会长期霸占客户端的 `-max-inflight-commands 256` 配额。

### 根因 4（次生 Bug）：`planAdd` 全局淘汰循环绕过 `maxBatchCommands` 与 `cancelAll` 切块越界

`itch-replay.log` 中出现多条 `ordered batch size 833 exceeds max in-flight commands 256`（导致循环切换处集中出现错误，累计 `errors = 3,358`）：

1. `cmd/itchreplay/batch.go:164-170` 的 `planAdd` 中：
   ```go
   for p.projectedGlobalLive() >= p.worker.cfg.maxOutstanding {
       if !p.planEviction("") { ... }
   }
   ```
   32 个并发 worker 同时下单可能短时使全局 `live_orders` 超过 `maxOutstanding` 数百单；此时单个 `planAdd` 会在一次调用内循环追加数百条淘汰撤单（例如 `833` 条），绕过了 `handleBatch` 外层 `if len(planner.commands) >= w.cfg.maxBatchCommands-2` 的切批保护，最终被 `submitBatch` 拒绝。
2. `cmd/itchreplay/worker.go` 的 `cancelAll()` 使用 `chunkSize := w.cfg.batchSize`（`256`）而非 `w.cfg.maxBatchCommands`（`128`），在每轮文件 `EOF` 重置时一次性申请全部 `256` 个全局信号量配额，引发短暂阻塞。

---

## 三、修复方案

### 修复 1：只对入口冻结施压，放行撮合后解冻与结算

- 在 `internal/account/durable/store.go` 中区分**准入类写入**（`Reserve` / `ReserveBatch`）与**完成类写入**（`ReleaseReservation` / `ReleaseReservations` / `SettleTrade` / `SettleTrades` / `EnsureAccounts`）：
  - 仅准入类写入调用 `waitProjectionLag(ctx)`；
  - 已完成撮合的解冻与结算直接入 `s.queue` 落账户 WAL 并释放内存冻结，不再二次撞墙。
- 收益：单个 `AppendBatch` 最多只经过 1 次背压点，立即消除“二次撞墙”导致的 `2.2s ~ 2.4s` 延迟，并更快归还客户端 in-flight 配额。

### 修复 2：用公平广播唤醒 + 投影速率平滑限流替代锯齿全停

1. **广播唤醒替代单令牌 channel**：将 `s.wake` 改为受互斥锁保护的关闭-重建广播 channel（或 `sync.Cond` + `ctx` 监听），或者改用 FIFO 准入令牌队列，确保投影推进后按到达顺序唤醒等待者，杜绝跨周期饥饿。
2. **缩小单次投影事务粒度**：将 `EXCHANGE_ACCOUNT_PROJECTION_BATCH_SIZE` 从 `128` 降至 `16 ~ 32`，使单次 MySQL 投影提交耗时从 `~1.12s` 降至 `~150 ~ 280 ms`（`Com_commit` 从 `1.1/s` 升至 `4 ~ 8/s`，fsync 增量可忽略）。
3. **平滑速率整形（推荐）**：基于 `runProjector` 过去窗口的实际 WAL 投影速率（EWMA）维护平滑令牌桶（配合 `lag` 比例减速：当 `lag` 位于 `[512, 1024]` 时线性放缓准入速率），让 `lag` 稳定在软水位附近平滑流动，彻底消除“50 ms 冲满 -> 1.1s 全停”的锯齿震荡。

### 修复 3：跨 WAL Record 合并同类投影 SQL（突破 `3,800 cmd/s` 投影上限）

在 `AccountBatchStore.ApplyMutations` 中，对同一 MySQL 事务内的连续同类型 mutation 做无依赖合并：

- 连续 `MutationReserveBatch`（且无重复 `reservation_id`）合并为一次 `reserveReservationsTx`；
- 连续 `MutationReleaseReservations`（且不引用同批尚未提交的 `ReserveBatch`）合并为一次 `releaseReservationsTx`；
- 遇到跨类型 `reservation_id` 依赖或 `MutationSettleTrades` 时按序刷新分段。

可将每 128 条 WAL mutation 的 SQL 次数从 `~1,000` 条降至数十条，显著压低单事务耗时并拉高投影吞吐上限。

### 修复 4：压测准入策略明确化

在 `-speed 100000` 持续开环过载下，只要供给速率大于 MySQL 投影上限：

- 若目标是**测低延迟 p99**：应在系统投影拐点内（例如当前稳态的 70%~80%）测延迟，或开启**快速过载拒绝**（当 `lag >= MaxProjectionLag` 时直接返回 `ErrOverloaded` 而不是阻塞等待）；
- 若目标是**测背压稳态吞吐**：需采用上述修复 1 + 修复 2，将排队等待压缩到单次小投影周期（`< 250 ms`）内。

### 修复 5：修复 `cmd/itchreplay` 淘汰越界与 `cancelAll` 切块

1. 在 `batch.go` 的 `planAdd` 全局淘汰循环中检查当前 `len(planner.commands)`，达到 `maxBatchCommands - 2` 时提前结束本批并 flush，或由 `flushPlanner` 按 `maxBatchCommands` 安全分段提交（保持原命令顺序）；
2. 在 `worker.go` 的 `cancelAll()` 中改用 `chunkSize := min(w.cfg.batchSize, w.cfg.maxBatchCommands)`。

## 四、落地结果

- 仅 `Reserve` / `ReserveBatch` 执行投影滞后准入；`ReleaseReservation(s)`、
  `SettleTrade(s)`、账户初始化和充值不再被投影水位阻塞。
- `waitProjectionLag` / `waitProjected` 使用关闭-重建广播 channel，投影推进时唤醒
  所有等待者，不再发生单令牌跨周期饥饿。
- `EXCHANGE_ACCOUNT_PROJECTION_BATCH_SIZE` 默认值改为 `32`。
- 开环 soak 开启 `EXCHANGE_ACCOUNT_PROJECTION_REJECT_OVERLOAD=true`，达到高水位
  立即返回可重试 overload；replay 对完整 batch 按原序退避重试，不做部分命令穿越。
- MySQL `ApplyMutations` 将连续且同 `CreatedAt` 的 `ReserveBatch` /
  `ReleaseReservations` 合并为单个事务内批量操作，减少逐 mutation SQL 开销。
- 同步清算模式仍保留一个只处理终态订单的 Clearing consumer；成交结算由 Gateway
  同步完成，PrivateData trade 投影和余额推送通过因果屏障保持顺序。
- 完整持久化 soak 默认使用异步 Clearing，成交结算不再占用撮合请求返回路径。
- `planAdd` 的全局淘汰增加 `maxBatchCommands` 边界；`cancelAll` 使用
  `min(batchSize, maxBatchCommands)` 切块。
