# 分片完整持久化 8 小时重放排查（`20261209T133742Z`）与 100K–800K/s 提速方案

本文针对移除 `lightweight` 模式、上线 32 分片完整持久化链路（`Event Router -> Sharded Durable Outbox -> Clearing / Kafka Dispatcher -> Sharded Streaming Snapshot`）后的首轮 8 小时全标的 NASDAQ ITCH 长稳压测（运行目录 `/var/lib/crypto-exchange/nasdaq-multisymbol-soak/runs/20261209T133742Z`，运行时间 `2026-12-09 21:37:42 CST` 至 `2026-12-10 05:37:46 CST`）进行问题诊断，并给出从当前 `~768 cmd/s` 演进至 **`100K – 800K cmd/s`** 的三梯队提速路线与物理机容量上限评估。

完整 8 小时运行指标、内存/碎片/GC/CPU 压力记录与标准 `.pprof` 归档见：

```text
docs/testing/2026-12-10-sharded-full-persistence-8h-soak/README.md
docs/testing/2026-12-10-sharded-full-persistence-8h-soak/profiles/
```

关联文档：

```text
docs/architecture/storage/sharded-full-persistence-design.md
docs/architecture/market-data/projection-backpressure-p99-diagnosis.md
docs/architecture/storage/account-durable-memory.md
docs/agent-guides/grafana-nasdaq-replay.md
```

---

## 一、本轮 8 小时运行总体结论

- **已验证通过的能力**：
  - 完整持久化链路在 12,056 个市场下稳定运行 8 小时，无崩溃、无 OOM、无重启；
  - Kafka、ClickHouse、MySQL 三方成交记录严格一致，均为 **`172,184`** 笔；
  - `kafka_dispatcher_retries = 0`、`kafka_dispatcher_cursor_lag = 0`、`outbox_backlog = 0`；
  - 12,056 个市场分片流式快照耗时仅 **`0.731 s`**，进程打开文件描述符收敛至 **`188` 个**，Exchange 终态 RSS 稳定在 **`1.47 GiB`**。
- **仍存在的 6 个核心问题**（详见第二节）：
  1. **`outbox.(*Outbox).ReadAfter` 二次方重扫 WAL**，8 小时累计分配 **`7.14 TB`**（占 Exchange 全进程 `94.93%` 堆分配），触发 `19,049` 次 GC 并白白消耗 ~1.5 核 CPU；
  2. **真实有效吞吐仅 `768 cmd/s`**（`22,114,204` 条真实受理命令 vs Replay 侧 `99,228,809` 次提交尝试，**77.7% 是过载重试**），由 `clearing.Consumer` 逐条单数 `ReleaseReservation` + `ApplyMutations` 未合并单数释放引发 **17 倍 Account WAL 写放大**；
  3. **`280,873` 次 `account_domain_errors_total` 业务拒绝**，主要来自 `OrderStatusFilled` 终态事件在 `SettleTrades` 已清空 reservation 后仍重复调用 `ReleaseReservation` 触发 `ErrReservationNotFound`；
  4. **退出清理错误从 `73` 跃升至 `556`（+483）且无日志、服务端残留 8 张孤儿订单**（`cancelAll` 失败不重试直接 `continue` 并强行清零 `live_orders`，且错误日志 `%1000` 采样 + 顶层错误未打印导致盲区）；
  5. **Account Projection 出现 2 次 `context deadline exceeded`**（`01:01:44` 与 `05:02:42` 整点快照与投影 I/O 重叠触发 10s 事务超时，随后自动追平）；
  6. **常驻 `12,056` 个 `sequencer.Market` 协程与宿主盘 96% 空间告警**（仅剩 11 GiB）。

---

## 二、六个问题的代码级根因定位

### 2.1 `outbox.(*Outbox).ReadAfter` 的 $O(N^2)$ WAL 重扫（7.14 TB 分配炸弹）

对运行结束后的 Exchange 进程（`PID 3239630`）抓取 `heap`（`alloc_space`）显示，全进程累计分配 `7.53 TB`（`7,525,969 MB`），其中 **`94.93%`（`7.14 TB`）** 来自 `outbox.ReadAfter`：

```text
7,144,434 MB (94.93%)  internal/persistence/outbox.(*Outbox).ReadAfter
2,801,220 MB (37.22%)    ├─ internal/persistence/wal.readRecord
  118,327 MB ( 1.57%)    ├─ internal/persistence/wal.segmentPaths (os.ReadDir 61.2 GB)
   41,734 MB ( 0.55%)    └─ bufio.NewReaderSize
```

- **代码位置**：`internal/persistence/outbox/outbox.go:166-190` 与 `internal/persistence/wal/wal.go`（`IterateFrom`）。
- **根因**：`clearing.Consumer`（每批 64 条）与 `kafka.Dispatcher`（每批 256 条）每次消费都调用 `outbox.ReadAfter(after, limit)` -> `o.log.IterateFrom(after+1, ...)`。`IterateFrom` 每次调用都会：
  1. 获取 `l.mu.Lock()`（与并发写入同一分片的 `AppendBatch` 产生互斥锁竞争）；
  2. 调用 `os.ReadDir` 枚举段文件；
  3. 重新打开段文件，从上一个 checkpoint（或段头字节 0）开始顺序读取并分配 `[]byte` 丢弃所有 `index <= after` 的历史记录，直到读到 `after+1`；
  4. 读完 64 条后关闭文件，下一次调用再次从 checkpoint 重扫。
- **后果**：单份 64 MB Outbox 段文件被扫描上千次，产生 **~1,500 倍读取与堆分配放大**，8 小时分配 `7.14 TB`、触发 `19,049` 次 GC（平均每 `1.51s` 一次）并消耗平均 **`2.12 核`** CPU（仅处理 `768 cmd/s`）。

### 2.2 真实吞吐仅 `768 cmd/s` 与 77.7% 重试口径失真

- **真实受理 vs Replay 统计**：
  - Exchange `crypto_exchange_sequencer_accepted_total = 22,114,204`（`11,025,940 Place + 10,916,876 Cancel + 171,369 Exec + 19`），8 小时平均真实速率仅 **`767.7 cmd/s`**；
  - Replay `summary.json` 记录 `commands = 99,228,809`，其中 **`77,114,605` 条（77.7%）** 为被 `ErrProjectionOverloaded` 快速拒绝后的重复提交；
  - `cmd/itchreplay/batch.go:476-485` 在检测 `ErrProjectionOverloaded` **之前**就调用了 `w.state.commands.Add` 与 `w.metrics.recordBatch`，大量 ~1ms 快速拒绝样本拉低了面板 `p50=1.39ms / p99=128ms`，掩盖了含退避重试的真实端到端延迟（`1.5s ~ 2.5s`）。
- **17 倍 Account WAL 写放大**：
  - `account_durable_index = 11,656,756` 对应 `22,114,204` 条命令，每条 Account WAL record 仅承载 **`1.90` 条命令**（对比 `asyncClearing=false` 时的 **`33.2` 条/record**，写放大 **17.5 倍**）；
  - `internal/clearing/consumer.go:105-115` 的 `HandleBatch` 只批量聚合了 `EventKindTrade`，对每条终态订单（撤单/成交完结）逐条调用单数 `c.accounts.ReleaseReservation`；
  - `internal/storage/mysql/account_batch_store.go:411-455` 的 `ApplyMutations` 仅合并了复数 `MutationReserveBatch` 与 `MutationReleaseReservations`（且要求毫秒级 `CreatedAt` 完全相等），**未合并单数 `MutationReleaseReservation`**，导致每秒 ~356 笔撤单全部走逐行 5 条 SQL（`releaseReservationTx` 累计分配 `53.6 GB`），MySQL 投影 400 rec/s 仅能换来 `768 cmd/s`；
  - 同时 `clearing.Consumer` 发出的单数 `ReleaseReservation` 不受 `waitProjectionLag` 约束，每次放行后瞬间将 `projection_lag` 推高至 **`1,304 ~ 5,240`**，迫使 Replay 32 个 worker 在 `batch.go:408` 陷入 `50ms -> 1s` 盲目指数退避循环。

### 2.3 `280,873` 次 `account_domain_errors_total` 业务拒绝

- 成交发生时，`MemoryStore.SettleTrades`（`internal/account/memory_store.go:621-630`）在买方或卖方 reservation `remaining == 0` 时直接 `delete(s.reservations, id)`；
- 紧接着 `EventKindOrderState`（`OrderStatusFilled`）到达 `clearing.Consumer.handleOrderState`（`internal/clearing/consumer.go:181-189`），该方法不区分订单是否已被成交清算完毕，无条件再调用一次 `ReleaseReservation(ctx, id)` -> 写入一条 Account WAL -> 在 `MemoryStore` 命中 **`ErrReservationNotFound`** 记入 `account_domain_errors_total`（`172,184` 成交 × ~1.6 张完全成交单 ≈ `280,873` 次），随后被 `clearing.Consumer` 忽略。

### 2.4 退出清理期 +483 错误失明与服务端残留 8 张孤儿单

- **终态现场**：Replay `summary.json` 显示 `live_orders = 0`，但 Exchange 仍残留 **8 张活动订单**，分布在 6 个市场：`SQQQ-USDT (3)`、`CRCA-USDT (1)`、`NIO-USDT (1)`、`NVDL-USDT (1)`、`PMN-USDT (1)`、`SMX-USDT (1)`。
- **原因一（`cancelAll` 丢块不重试并强制清零）**：`cmd/itchreplay/worker.go` 中 `cancelAll()` 直接调用 `w.submitBatch(ctx, commands[start:end])`，**未经过重试循环**；遇到任意错误直接 `continue` 跳过整块撤单，循环结束后无条件执行 `w.state.liveOrders.Add(-int64(len(w.orders)))` 并重置为空 map。
- **原因二（错误采样盲区）**：`worker.go` 的 `recordError` 仅在 `errors % 1000 == 0` 时写日志（总错误 `556 < 1000`，整轮零打印）；且 `batch.go:482-492` 在 `w.client.AppendBatch` 返回顶层错误时直接累加 `len(commands)`（如 4 批约 128 条即 `+483`），但**完全没有调用任何日志输出**。
- **原因三（混合批半执行泄漏）**：`batch_ingest.go:108-127` 在 `ReserveBatch` 返回 `ErrProjectionOverloaded` 时仅拒绝 `Place` 命令，同批的 `Cancel` 仍会进入 `Sequencer` 执行成功，客户端 `resultsOverloaded` 判定为 `false` 放弃重试，造成本地订单簿与服务端状态漂移。

### 2.5 Account Projection 2 次 `context deadline exceeded`

- `journalctl -u crypto-exchange.service` 记录于 `01:01:44`（index `5,152,318`）与 `05:02:42`（index `10,896,112`），均出现在整点后 1–2 分钟，系 30 分钟 Account 快照、32 分片 Orderbook 快照与 MySQL 投影写盘 I/O 叠加，使单批事务超过 `EXCHANGE_ACCOUNT_BATCH_TIMEOUT=10s`（观测到单批最长 `5.92s+`），随后 `runProjector` 1s 后重试追平。

---

## 三、如何提高运行速度：三梯队演进路线（从 `768/s` 到 `100K–800K/s`）

### 第一梯队：消除当前实现浪费（`768 cmd/s -> 5K ~ 15K cmd/s`，CPU 降 ~70%）

1. **Outbox 消费者改用顺序 `wal.Follower`（消除 7.14 TB 分配）**：
   - 在 `internal/persistence/outbox` 中为默认消费者（`RunBatch`）与命名游标消费者（`kafka.Dispatcher`）各自维护一个 `wal.Follower`（复用 `internal/persistence/wal/follower.go`，保持打开的文件句柄与顺序字节偏移）；
   - `ReadAfter` 仅用于冷启动定位或回退，正常消费路径走 `O(1)` 顺序读，消除 `os.ReadDir`、重复开闭文件与 `l.mu.Lock()` 写阻塞。
2. **`clearing.Consumer` 批量解冻 + `ApplyMutations` 跨记录合并（消除 17 倍写放大）**：
   - `clearing.Consumer.HandleBatch` 聚合连续终态订单调用一次复数 `ReleaseReservations(ctx, ids)`（`BatchSize` 提至 `256`）；
   - 对 `OrderStatusFilled` 且在内存中已由 `SettleTrades` 清空 reservation 的订单跳过 `ReleaseReservation`（或在 `durable.Store` 写 WAL 前对内存已知不存在的 `ReleaseReservation` 快速返回 `0, nil`，不写无用 WAL 也不计入 `domainErrors`）；
   - `AccountBatchStore.ApplyMutations` 将单数 `MutationReleaseReservation` 与复数 `MutationReleaseReservations` 统一合并为单次 `releaseReservationsTx`，并**移除 `mutations[end].CreatedAt == mutation.CreatedAt` 的强相等条件**（允许跨毫秒批量合并）。
3. **修复 Replay 背压退避、清理可靠性与指标口径**：
   - `batch_ingest.go`：遇到 `ErrProjectionOverloaded` 时**整批原子拒绝**，不再放行同批中的 `Cancel`；
   - `batch.go`：将过载重试拆分到 `crypto_exchange_itch_overload_retries_total`，不再混入 `commands` 与 `batch_duration_seconds`；引入全局共享 **AIMD 自适应速率限流器** + 短抖动退避（`5ms ~ 50ms`，`±30%` jitter）替代 `50ms -> 1s` 盲目指数休眠；
   - `worker.go`：`cancelAll()` 走带重试的可靠提交，仅在真正成功时扣减 `live_orders`；`recordError` 改为“前 20 条必打 + 按错误类别限频”，且在 `submitBatch` 顶层错误处同样输出日志。

### 第二梯队：突破单机 `100K – 350K cmd/s`（核心去 MySQL 同步背压 + 合并 WAL）

> [!IMPORTANT]
> 只要 MySQL 逐单写 `ledger_entries` 与增删 `account_reservations` 仍通过 `MAX_LAG` 约束入口，单机物理上限即锁死在 `~15K – 30K/s`。要稳定迈入 **100K/s+**，必须完成以下三项架构解耦：

1. **4 套 WAL 收敛为 1 套权威 Command WAL（4 次 `fdatasync` -> 1 次）**：
   - 参考 `docs/architecture/storage/wal/event_sourcing.md` 与 LMAX 流水线：
     ```text
     Gateway (无状态解码)
       -> Sequencer (定序 + Command WAL 组提交，唯一 1 次 fdatasync，MaxBatchBytes = 2~4 MB)
       -> 确定性内存单写核心 (Reserve -> Match -> Release/Settle 全内存顺序执行，零额外 Account WAL)
       -> 下游扇出 (RingBuffer -> 行情 / 私有推送 / Trade-Only Outbox -> Kafka -> ClickHouse)
     ```
   - 取消独立 `account/wal`，崩溃恢复统一从**联合快照（Orderbook + Account 内存余额/冻结）+ Command WAL 单趟重放**确定性重建。
2. **MySQL 退居低频净余额投影，摘除入口 `MAX_LAG` 背压**：
   - 不再逐单向 MySQL 写入瞬态 `account_reservations` 与逐笔 `ledger_entries`；
   - 定时（每 `200ms ~ 1s`）按 `(user_id, currency)` 聚合余额净变更做一次批量 `UPSERT` 刷盘，全量成交明细通过 **Trade-Only Outbox -> Kafka -> ClickHouse** 异步列存落盘。
3. **移除 Gateway 全局 `ex.mu` 与热路径堆分配**：
   - 将 `ex.Orders / orderMarkets / orderOwners` 从全局互斥锁下沉至分片/订单簿内部维护；
   - 内存 reservation key 改用 `uint64(OrderID)`，消除 `"order:" + id.String()` 分配；
   - Replay 侧将 `-max-inflight-commands` 升至 `4,096 ~ 16,384`、`-max-batch-commands` 升至 `512 ~ 1,024`。

### 第三梯队：稳定冲刺 `400K – 800K cmd/s`（多核分片 WAL + 物理机部署）

1. **全链路 $K = 6 \sim 8$ 独立分片**（参考 `docs/architecture/storage/wal/shard_wal.md`）：
   - 按 `partition-plan.json` 将 12,056 个市场划分为 $K = 6 \sim 8$ 个独立分片，每分片独占 `MPSC Ingress Ring -> Shard Sequencer + Shard Command WAL -> 1 个绑核单写核心协程`；
   - 将当前常驻的 `12,056` 个 `sequencer.Market` 协程压缩至 `K` 个（彻底消除 12K 协程调度与栈内存占用）。
2. **账户跨分片并行模型**：
   - 全仓模式：采用 LMAX 两段风控环（按 `user_id` 分片风控 -> 撮合分片 -> 按 `user_id` 分片结算，压测需启用多用户 `-user-ids 2000-2511`）；
   - 隔离保证金模式：按分片划转子账户配额，分片内 `Account + Orderbook` 合并到同一单写协程，零跨核同步。
3. **预解码并行压测流**：将 4.5 GB `.txt.gz` 离线预拆成按分片对齐的未压缩二进制块，消除单线程 gzip 解压瓶颈（上限 ~1.6M msgs/s）。

---

## 四、硬件上限评估：当前虚拟机 vs 16 核 Xeon Silver 4210R 物理机

| 架构阶段 | 当前机器<br>（32 vCPU QEMU 虚拟机，62G RAM，单虚拟盘仅剩 11G） | 目标物理机<br>（16 核 Intel Xeon Silver 4210R @2.40GHz，L3 13.8 MiB，100G RAM，1305 GiB 数据盘） | 核心限制因素 |
| --- | --- | --- | --- |
| **现状**（`20261209T133742Z`） | **`~768 cmd/s`**（实测） | **`~1K – 3K cmd/s`** | `outbox.ReadAfter` 重扫 + `clearing` 17 倍 WAL 放大 + MySQL 逐行删 |
| **第一梯队**（保留 MySQL 逐单背压） | **`~5K – 12K cmd/s`** | HDD: `~3K – 6K/s`<br>SATA SSD: `~10K – 20K/s`<br>**NVMe**: **`~15K – 30K/s`** | 单机 MySQL InnoDB 逐单写上限 |
| **第二梯队**（单统一 Command WAL） | **`~150K – 280K cmd/s`**<br>（p99 `5–15ms`） | HDD: `~60K – 120K/s`（p99 `20–40ms`）<br>SATA SSD: **`~200K – 350K/s`**（p99 `3–8ms`）<br>**NVMe**: **`~250K – 400K/s`**（p99 `1–5ms`） | 单排序协程 + 单 WAL 序列化写（4210R 单核 2.4–3.2GHz 上限约 350–400K/s） |
| **第三梯队**（$K = 6 \sim 8$ 分片 WAL） | **`~300K – 550K cmd/s`**<br>（受 QEMU 虚拟盘 I/O 锁与 11G 余量限制，无法长稳） | HDD: **`~100K – 200K/s`**（多 WAL 寻道反降，应退回单 WAL）<br>SATA SSD: **`~400K – 650K/s`**（p99 `5–20ms`）<br>**NVMe**: **`~600K – 1.0M cmd/s`**（p99 `2–10ms`） | `800K/s` 持续写盘约 `90–100 MB/s`；NVMe 可稳达目标，SATA 受共享通道限制 |
| **纯内存无 `fdatasync` 对照** | `~1.0M – 1.5M cmd/s` | `~1.2M – 1.8M cmd/s` | 12,056 市场工作集相对 13.8 MiB L3 的 LLC Miss |

### 物理机部署关键核对项

1. **先验证 1,305 GiB 数据盘介质与 `fdatasync` 延迟**：
   ```bash
   lsblk -d -o NAME,ROTA,TRAN,SIZE,MODEL
   fio --name=wal-sync --filename=/data/fio-wal-test.bin --size=2G \
       --rw=write --bs=256k --iodepth=1 --ioengine=sync --fdatasync=1 \
       --direct=0 --runtime=20 --time_based && rm -f /data/fio-wal-test.bin
   ```
2. **利用 100 GiB RAM 释放 GC**：设置 `GOMEMLIMIT=24GiB`、`GOGC=200~400`，将 GC CPU 压到 `< 2%`。
3. **13.8 MiB L3 缓存与核隔离**：将 `6~8` 核绑给撮合+WAL 分片单写协程，`4` 核给 Gateway / Outbox / Kafka Dispatcher，`4` 核给 MySQL / Kafka / ClickHouse；建议将压测发压端 `itchreplay` 放到独立机器或隔离核，避免污染撮合核 L3。
