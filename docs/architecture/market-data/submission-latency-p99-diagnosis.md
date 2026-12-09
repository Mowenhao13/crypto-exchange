# Submission Latency p99 异常诊断与修复方案

本文分析 NASDAQ ITCH `-speed 100000` 全标的重放时 Grafana
`Submission Latency p99` 峰值约 1.67~1.76 min、`>10s` 命令占比约 60%+ 的原因，
并给出分阶段修复方案。

原始测量、profile 与命令见：

```text
docs/testing/2026-12-08-nasdaq-submission-latency/README.md
docs/testing/2026-12-08-nasdaq-submission-latency/profiles/
```

相关设计与后续 P2 8 小时压测残余问题排查：

```text
docs/architecture/market-data/ordered-batch-ingest.md
docs/agent-guides/grafana-nasdaq-replay.md
docs/architecture/market-data/p2-soak-remaining-bottlenecks-diagnosis.md
docs/testing/2026-12-09-account-p2-8h-soak-diagnosis/README.md
```

## 结论摘要

| # | 问题 | 位置 | 影响 |
| --- | --- | --- | --- |
| 1 | **Account single writer 饱和（95%~99% busy）**，是全链路唯一瓶颈；吞吐上限约 300~360 cmd/s | `AccountBatchStore` + MySQL | 所有请求在 account 队列前排队 |
| 2 | 每个 reserve/release 逐行执行 5 条 SQL，并且每条都要 prepare/execute/close | `account_dao.go`、DSN 缺少 `interpolateParams=true` | 单条 SQL 约 0.5 ms，单个 account 事务平均约 405 ms |
| 3 | **批量被重新拆成 16 条一组，并按顺序同步等待** | `ReserveBatch` / `ReleaseReservations` 的 chunk 循环 | 一个 N 命令 batch 需要 `ceil(N/16)` 次串行 account 往返，尾延迟随 batch 大小线性增长 |
| 4 | 每个 batch 都重复 `EnsureAccounts`，没有缓存 | `ensureBatchAccounts` | 每个 batch 多 1~6 次串行 account 往返；快照中约 25% 的 in-flight batch 卡在这里 |
| 5 | `resolveBatchOrderOwners` 每个 batch 全量重建 owner map，复杂度 O(全部挂单) | `batch_ingest.go` | 占 Exchange CPU 38.9%，GC 占 16.5%，并且持有 `ex.mu.RLock` 阻塞写者 |
| 6 | 单用户配置导致 `ex.Orders[2000]` 是 8.7 万元素切片，`removeUserOrderReference` 复杂度 O(N) 且持有写锁 | `server.go`、`-user-ids 2000` | 持锁时间长、CPU 增加，并发生自成交 |
| 7 | 同步清算按 trade 逐条 `SettleTrade` | `handleMatches`，`EXCHANGE_ASYNC_ACCOUNT_CLEARING=false` | 每笔成交再增加一次串行 account 往返 |
| 8 | 在饱和串行资源前增加并发（1023 lanes + agilePool）只会抬高排队长度 | replay scheduler / batchExecutor | Little's Law：延迟 ≈ in-flight / 吞吐；吞吐不变 |
| 9 | 100000x 是开环过载，指标度量的是队列容量，不是系统速度 | `pace()` 永远不 sleep | p99 由 backpressure 边界决定 |

> [!IMPORTANT]
> 有序批量提交和 agilePool 优化的是**客户端并发**和 **CPU 预检**，但瓶颈是
> **串行的 MySQL account writer**。在饱和的串行资源前增加 worker，不会提高
> 吞吐，只会让更多请求排队。agilePool 本身没有问题，只是没有作用在瓶颈上。

## 证据

### 1. 队列分布：只有 account 有积压

运行约 53 min 时采样：

```text
crypto_exchange_sequencer_in_flight              0
crypto_exchange_sequencer_ingress_queue_depth    0
crypto_exchange_sequencer_ordering_queue_depth   0
crypto_exchange_account_queue_depth              75~77
crypto_exchange_batch_pool_queued/pending        0 / 0
crypto_exchange_itch_queue_depth                 678~7757
```

Sequencer、WAL 和 matching 处于空闲状态，所有积压都在 account 队列，以及
replay 侧因 backpressure 堆积的 lane 队列。

### 2. Goroutine 快照：所有 in-flight AppendBatch 都在等待 account

```text
42  AppendBatch -> reserveBatchFunds   -> ReserveBatch        -> AccountBatchStore.submit (wait)
16  AppendBatch -> ensureBatchAccounts -> EnsureAccounts      -> AccountBatchStore.submit (wait)
 6  AppendBatch -> ReleaseReservations                        -> AccountBatchStore.submit (wait)
 1  AppendBatch -> finalizeBatchPlaceLimit -> SettleTrade     -> AccountBatchStore.submit (wait)
 0  AppendBatch -> Sequencer.SubmitBatch
```

### 3. Account writer 利用率

20 s 窗口内：

```text
account_batch_duration_seconds_total   0.951 s/s    -> writer 95% busy
account_batches_total                  2.35 /s      -> 平均 405 ms / transaction
account_commands_total                 62.3 /s
sequencer_accepted_total               285 /s       -> 系统真实吞吐
MySQL Com_stmt_execute                 1771 /s
MySQL Com_commit                       2.4 /s
MySQL Innodb_row_lock_time             0            -> 没有行锁竞争
```

全程累计：exchange 运行 3175 s，account batch 累计耗时 3155 s，利用率
**99.4%**。

因此，瓶颈不是锁竞争，也不是 fsync/commit 次数（commit 只有 2.4/s），而是
**单连接、逐行、逐 SQL 往返的串行执行**：

```text
每个 reserve：SELECT reservation FOR UPDATE
           + SELECT balance FOR UPDATE
           + UPDATE balance
           + INSERT reservation
           + INSERT ledger
每个 release：SELECT reservation FOR UPDATE + SELECT balance FOR UPDATE
           + UPDATE balance + DELETE reservation + INSERT ledger
```

`Com_stmt_prepare = Com_stmt_execute = Com_stmt_close` 约为 3926 万。DSN
没有设置 `interpolateParams=true`，所以每条参数化 SQL 都要先 prepare，再执行和
关闭，至少需要 2 次网络往返，同时 server 端每次都要解析 SQL。

吞吐上限估算：

$$
\lambda_{max} \approx \frac{1}{5\ \text{stmt} \times 0.54\ \text{ms}} \approx 370\ \text{ops/s}
$$

这与观测到的 285~360 cmd/s 一致。

### 4. Little's Law 解释 p50 和 p99

$$
W = \frac{L}{\lambda}
$$

- λ ≈ 285~360 cmd/s，受 account writer 限制。
- L ≈ 65 个 in-flight AppendBatch × 平均几十条命令，约 4000 条命令。
- W ≈ 4000 / 300 ≈ **13 s**，与 Prometheus p50 12.99 s、平均 15.3 s 吻合。

p99 被拉到 50~105 s，原因是问题 #3：

```text
batch 往返次数 ≈ EnsureAccounts(1~6) + ceil(R/16) + ceil(C/16) + trades
单次往返       ≈ account 队列等待 + 1 个事务周期 ≈ 0.4~0.8 s
```

| batch 命令数 | 串行 account 往返 | 预期延迟 |
| --- | --- | --- |
| 20（平均） | 约 5~9 | 约 4~7 s（status.jsonl per-batch p50 约 6 s） |
| 500 | 约 35~40 | 约 15~30 s |
| 2048 | 约 130~135 | 约 50~105 s |

另外，Prometheus 对 batch 内每条命令记录相同耗时。大 batch 的命令数多、耗时也最长，
因此 command-weighted p99 会远高于 per-batch p99（27 s）。

30 min 内 bucket 分布：

```text
<=1s    0.4%
<=5s   13.5%
<=10s  41.1%   -> >10s 约 59%（Grafana 显示 64%）
<=30s  90.4%
<=60s  99.2%
```

最快样本也大于 100 ms，等于一个 account 事务周期的下限。

### 5. CPU 与 Heap Allocation Profile（Exchange，30 s，164% CPU）

CPU 热点（`exchange-cpu-30s.pprof`）：

```text
38.9%  resolveBatchOrderOwners      (mapassign_fast64 37.6%, map split 23.9%)
20.2%  AccountBatchStore.run        (MySQL 包读写 syscalls、Prepare 6.1%、stmt.Close 3.9%)
16.5%  gcBgMarkWorker               (分配速率约 58 MB/s，GOGC=50)
 3.4%  removeUserOrderReference
```

累计堆分配热点（`exchange-heap.pprof`，`alloc_space` 总计 158.19 GB）：

```text
92.40% (146.16 GB)  (*Exchange).resolveBatchOrderOwners
 1.19% (  1.89 GB)  database/sql.driverArgsConnLocked
 1.01% (  1.60 GB)  sequencer.New.func1
```

Replay 进程 CPU 只有 3.6%，基本在空闲等待。replay 侧和 agilePool 都不是瓶颈。

`resolveBatchOrderOwners` 每个 batch 都执行：

```go
ex.mu.RLock()
owners := make(map[engine.OrderID]int64)
for userID, orders := range ex.Orders {   // 约 8.7 万挂单
    for i := range orders { owners[orders[i].ID] = userID }
}
```

约 65 个并发 batch 会各自无容量预估地构建并分裂一个 8.7 万项的 map，贡献了全进程
**92.4% 的累计堆内存分配**和 **16.5% 的 GC 标记 CPU**。它目前不是 50~105 s 延迟的
直接阻塞点，但已经是 CPU 和 GC 的第一热点；account 瓶颈修复后，它会立即成为下一个
吞吐上限。同时它持有 `ex.mu.RLock`，当 `finalizeBatchPlaceLimit` 和
`removeUserOrderReference` 请求写锁时，Go `sync.RWMutex` 会阻塞后续读者进入，形成
读写锁 convoy。

## 修复方案

按收益/风险比排序。P0 改动小，可在 feature 分支内完成；P1/P2 是结构性改动。

### P0-1 消除 chunk 串行等待（问题 #3）

当前实现：

```go
for start := 0; start < len(requests); start += 16 {
    chunk := s.reserveBatchChunk(ctx, requests[start:end], createdAt) // 阻塞等待
}
```

方案 A：一次入队、按权重切分事务（推荐）

```go
// 一个 batch 只提交一个 accountBatchRequest，并携带 weight = len(requests)
err := s.submitWeighted(ctx, len(requests), func(opCtx context.Context, tx *sqlx.Tx) error {
    for i := range requests { results[i] = reserveTx(...) ... }
    return nil
})

// collect 以 weight 而不是请求数作为上限
for totalWeight < s.options.MaxBatchWeight { ... }   // 例如 4096 行操作
```

方案 B：流水线入队

同一个 goroutine 先把所有 chunk 依次 `enqueue`，再统一等待 `done`。MPSC 按
FIFO 处理，因此同一调用方的 chunk 顺序不变。

两种方案的语义差异：基础设施错误只回滚出错的 chunk/事务，结果仍逐条返回。目前的
做法是 chunk k 失败后，把 k 之后的请求全部标为失败；方案 B 下后续 chunk
可能已经提交，因此需要按 chunk 返回真实结果。方案 A 没有这个问题。

预期：每个 batch 的 reserve 往返从 `ceil(R/16)` 次降为 1 次，2048 条命令的
batch 延迟从 50~105 s 降到 1~2 个事务周期。

### P0-2 缓存已确保的账户（问题 #4）

```go
type accountKey struct{ userID int64; currency string }
ensured sync.Map // accountKey -> struct{}

func (ex *Exchange) ensureBatchAccounts(...) {
    // 只对缓存未命中的 key 调用 EnsureAccounts；多个缺失 key 合并为一次 submit
}
```

账户只增不删，因此缓存不需要失效。`EXCHANGE_SEED_MARKET_ASSETS=true` 已经在
启动时 seed，也可以在 seed 完成后直接预热缓存。

预期：每个 batch 减少 1~6 次串行往返。

### P0-3 DSN 增加 `interpolateParams=true`（问题 #2）

```text
...&parseTime=true&loc=UTC&interpolateParams=true
```

go-sql-driver 会在客户端安全转义参数，从而省掉 `COM_STMT_PREPARE` /
`COM_STMT_CLOSE`，使每条 SQL 从 2 次以上往返降到 1 次。前提是连接字符集为
utf8mb4（当前满足），不能使用 big5/gbk/sjis 等多字节不安全字符集。

预期：account 事务耗时下降约 40%~50%，吞吐约提升 1.6~2 倍。仅改配置，可以先在
staging 验证。

### P0-4 Owner 索引改为增量维护（问题 #5/#6）

```go
// Exchange 新增，与 ex.Orders/orderMarkets 在同一把锁内维护
orderOwners map[engine.OrderID]int64

// 用户挂单从 slice 改为集合，删除从 O(N) 降为 O(1)
Orders map[int64]map[engine.OrderID]Market
```

`resolveBatchOrderOwners` 只需对 batch 内的 cancel 查找 `orderOwners[id]` 和
`orderMarkets[id]`，复杂度从 O(全部挂单) 降为 O(batch)，持锁时间也降到微秒级。
需要同时检查 HTTP 查询接口中 `ex.Orders` 的遍历语义。

预期：消除 39% 的 CPU，并大幅降低 GC 压力。

### P0-5 成交清算批量化（问题 #7）

`AppendBatch` 收集整个 batch 的 `TradeEvent`，然后调用一次已有的
`SettleTrades`；或者在压测时启用 `EXCHANGE_ASYNC_ACCOUNT_CLEARING=true`，让清算走
异步 consumer。sequencer 拒绝后的 `releasePreparedReservation` 也应合并为一次
`ReleaseReservations`。

### P0-6 Replay 侧准入控制与度量修正（问题 #8/#9）

1. **限制全局 in-flight 命令数**，不再让 1023 个 lane 都持有 batch：

   ```text
   target_inflight ≈ λ_capacity × W_target
   例如 λ = 600 cmd/s，W = 0.5 s -> in-flight 上限约 300 条命令
   ```

   使用一个带权 semaphore（weight = batch 命令数）。lane 数和 agilePool 容量不必
   超过它。
2. **限制单个 batch 的最大命令数**，例如 256，避免单 batch 服务时间过长。修复
   P0-1 后可以再放宽。
3. **补齐批量路径的请求超时**：`cmd/itchreplay/batch.go:379` 的 `submitBatch` 直接把
   8 小时的 `runCtx` 传给了 `w.client.AppendBatch(ctx, payloads)`，遗漏了单条路径
   `worker.go:412` 中的 `context.WithTimeout(ctx, w.cfg.requestTimeout)`（默认 15 s）。
   这正是单个 batch 能在队列里阻塞 76~105 s 而不触发 15 s 超时的直接原因。应为
   `submitBatch` 加上独立的 batch timeout，并在超时后明确记录 timeout 指标。
4. `scheduler.schedule` 在 `TrySubmit` 失败时，会在**源读取 goroutine**上同步执行
   `drain`，导致所有 lane 被阻塞，形成队头阻塞。应改为阻塞式 `Submit`，或者保持
   lane 处于 scheduled 状态，交给已有 worker 继续处理。
5. 指标：
   - 新增 `crypto_exchange_itch_batch_duration_seconds`（per-batch）和
     `crypto_exchange_itch_batch_size` histogram；
   - Exchange 侧新增分阶段 histogram：`decode/resolve`、`ensure`、`reserve`
     （含 account queue wait）、`sequencer`、`release`、`settle`；
   - 新增 `account_queue_wait_seconds` 与每个 batch 的 account 往返次数；
   - `recordBatch` 中每条命令调用一次 `Record`，2048 条命令就是 2048 次调用。
     改为 per-batch 记录，或者使用 exemplar/计数方式表达权重。
6. **压测方法**：100000x 是开环过载，p99 只反映队列边界。应先用阶梯 speed
   （如 1x、10x、100x...）找出 knee，并报告“在 p99 < SLO 时的最大吞吐”；100000x
   只用于验证过载行为（有界队列、拒绝、不 OOM）。

### P0-7 批量预检池按粒度使用

`batchExecutor.run` 为每条命令提交一个 agilePool task。单条预检只需微秒级，
closure、队列和 WaitGroup 的开销大于工作本身。建议：

```go
if count < 256 { for i := range count { work(i) } ; return }
// 大 batch 按 chunk（如 256 条）提交，每个 task 处理一段
```

profile 显示它目前不是热点。修改前后需要记录 benchmark，不要凭假设修改
（AGENTS.md 要求）。

### P1 Account 事务改为集合式 SQL（问题 #2 的根治）

在单个 account 事务中，按 `(user_id, currency)` 聚合 delta：

```sql
-- 1 条：幂等检查
SELECT reservation_id, user_id, currency, amount FROM account_reservations
 WHERE reservation_id IN (?, ?, ...) FOR UPDATE;
-- 1 条：锁定涉及的余额行（单用户时只有几行）
SELECT user_id, currency, available, frozen FROM user_assets
 WHERE (user_id, currency) IN ((?,?), ...) FOR UPDATE;
-- 在内存中按顺序逐条校验余额（保持逐条业务错误语义）
-- U 条：每个余额行一条 UPDATE（或一条 INSERT ... ON DUPLICATE KEY UPDATE）
-- 1 条：多行 INSERT account_reservations
-- 1 条：多行 INSERT ledger_entries
```

一个包含 K 次 reserve 的事务，SQL 数从 `5K` 降为约 `4 + U`。K=1000 时约减少
1000 倍。内存中仍按输入顺序逐条扣减余额，因此“第 i 条资金不足”的语义不变。
release 同理（`DELETE ... WHERE reservation_id IN (...)`）。

同时评估 `ledger_entries`（当前 128 万行，索引 223 MB > 数据 198 MB）的二级索引负担。
当前表除 `PRIMARY(id)` 外还维护了 3 个二级 B-Tree 索引：
`idx_ledger_user_currency_id(user_id, currency, id)`、
`idx_ledger_reservation(reservation_id)`、`idx_ledger_reference(reference)`；
`account_reservations` 则以随机字符串 `PRIMARY(reservation_id)` 作为聚簇索引并高频
INSERT/DELETE。热路径写入应只保留唯一幂等或对账必需的最小索引，查询型索引移到
ClickHouse 异步投影。

预期：account 吞吐提升到约 2~5 万 ops/s，取决于 ledger 多行 insert 的速度。

### P2 Account 状态内存化（架构方向）

按 AGENTS.md 分层，持久化与结算应当**异步**进行。目标链路：

```text
Gateway -> Risk/Account single writer（内存余额、冻结，微秒级）
        -> Sequencer -> WAL（权威持久化）-> Matching
        -> Outbox -> MySQL projection（异步批量）
```

- 余额与 reservation 由内存单写者维护，恢复依赖 WAL replay + snapshot（与
  orderbook 相同）；
- 可以按 `user_id` 哈希分片成 N 个 account writer，并行度为 N。注意：当前 soak 只有
  **1 个用户**（`-user-ids 2000`、`EXCHANGE_SOAK_USER_COUNT=1`），分片没有收益。需要
  恢复多用户（如 `2000-2511`），同时评估 12,056 个市场 × 用户数带来的 seed 成本；
- MySQL 只承担异步投影，不再处于同步提交路径上。

线性一致性：reservation 的线性化点从 MySQL commit 移到 account 单写者的 apply。
需要扩展 Porcupine model，加入余额状态（reserve/release/settle 后余额非负、冻结
守恒），并验证 WAL replay 后状态一致。

## 线性化与顺序影响

| 修改 | 线性化点 | 顺序影响 |
| --- | --- | --- |
| P0-1 方案 A | 不变（account 事务 commit） | batch 内顺序不变；跨 batch 原本就不保证 reserve 顺序与 sequencer 顺序一致 |
| P0-1 方案 B | 不变 | 同一调用方 FIFO 入队，chunk 间可能插入其他 batch，这对资金预检可接受 |
| P0-2/3/4/5 | 不变 | 无 |
| P0-6 | 不变 | 只限制 in-flight，不改变 lane 顺序 |
| P1 | 不变 | 内存中按输入顺序校验，逐条错误语义不变 |
| P2 | 移到 account 单写者 apply | 需要新的 Porcupine model 和 WAL 恢复测试 |

## 预期效果

| 阶段 | account 往返/batch | 吞吐上限 | p99（同等 in-flight 上限） |
| --- | --- | --- | --- |
| 现状 | 5~135 | 约 300~360 cmd/s | 50~105 s |
| P0 | 1~2 | 约 600~700 cmd/s | 由 in-flight 上限决定，目标小于 1 s |
| P1 | 1 | 约 2~5 万 cmd/s | 小于 100 ms |
| P2 | 0（内存） | 受 sequencer/WAL group commit 限制 | 毫秒级 |

> [!WARNING]
> 在 100000x 开环压测下，只要输入速率大于吞吐，任何系统的延迟都会增长到队列
> 边界。P0-6 的准入控制决定的是“延迟有多大的上界”；P1/P2 才能提高吞吐。两者都
> 需要。

## 验证计划

1. 每项 P0 修改使用独立的 `feat/*` 分支和
   `~/projects/crypto-exchange-worktrees/<name>` 工作树。
2. 单元测试：
   - `ReserveBatch` 一个 batch 只调用一次 `submit`（计数 executor）；
   - 2048 条 reservation 的错误逐条对齐；
   - `ensureBatchAccounts` 缓存命中后不再 submit；
   - `resolveBatchOrderOwners` 在 10 万挂单下的耗时与 batch 大小线性相关
     （benchmark）。
3. `go test -race ./...`、`go vet ./...`。
4. Benchmark/profile：对比 P0 前后的 account 事务耗时、SQL/s、cmd/s、p50/p99、
   alloc/op、GC CPU，结果写入 `docs/testing/<date>-...`。
5. staging 全链路：阶梯 speed 找 knee，再跑 100000x 过载，记录
   `Submission Latency Overflow (>10s)`，目标是接近 0。
6. Porcupine：P0/P1 复用现有 model；P2 需要新增余额 model。
