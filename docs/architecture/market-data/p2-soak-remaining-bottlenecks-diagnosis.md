# P2 改造后 8 小时重放残余瓶颈排查与修复方案

本文针对 P0/P1/P2（有序批量提交、集合式 SQL 投影、`internal/account/durable` 内存单写 + WAL）落地后，8 小时全标的 NASDAQ ITCH 重放（运行目录 `/var/lib/crypto-exchange/nasdaq-multisymbol-soak/runs/20261208T183653Z`，结束于 `2026-12-09 10:36:53 CST`，Grafana `[5m]` 窗口归零于 `10:41:53 CST`）暴露出的三项残余问题给出根因证据与修复方案：

1. **`Submission Latency p99` 仍维持在秒级（`1.4s ~ 4.2s`，尖峰 `7.2s`），且吞吐随时间从 `~3,000 cmd/s` 退化 7 倍至 `423 cmd/s`**；
2. **`Top Market Order Concentration` 头部市场挂单数长期居高不下（稳定在 `440 ~ 521` 单）**；
3. **`NASDAQ Market Participation` 的 `active coverage %` 在后半程持续单调增长至 `95.84%`，没有回落趋势，且重放结束后依然保持不变**。

完整 8 小时采样指标、内存/GC/碎片/CPU/索引压力记录及归档 `.pprof` 见：

```text
docs/testing/2026-12-09-account-p2-8h-soak-diagnosis/README.md
docs/testing/2026-12-09-account-p2-8h-soak-diagnosis/profiles/
```

前序诊断与相关设计文档：

```text
docs/architecture/market-data/submission-latency-p99-diagnosis.md
docs/architecture/storage/account-durable-memory.md
docs/architecture/market-data/ordered-batch-ingest.md
docs/agent-guides/grafana-nasdaq-replay.md
```

> [!NOTE]
> 提交 `7ab4cbd` 将 `deploy/systemd/crypto-exchange-itchreplay.service` 中的 `-speed` 从 `100000` 调整为了 `80000`（代码默认值仍为 `100000`）。但无论 `80000x` 还是 `100000x`，供给速率均远超下游稳态容量，`pace()` 全程不休眠，系统始终处于开环反压满载状态。

---

## 结论总览

| 现象 | 根因定位 | 代码位置 | 量化影响 |
| --- | --- | --- | --- |
| **p99 维持秒级且越跑越慢** | 1A. `MemoryStore.SettleTrades` 每次调用都执行 `before := s.snapshotLocked()` 全库深拷贝，且 `tradeSettlements` 无淘汰机制无限增长 | `internal/account/memory_store.go` | 累计分配 **5.92 TB（占全进程 95.3%）**；后期单线程 account writer **96.3% 墙钟时间**耗在拷 map，GC 占 **54.5% CPU**；吞吐从 `3,000+` 跌至 `423 cmd/s`，p99 升至 `4.15s` |
| **p99 基线仍在 ~1s** | 1B. 开环压测打满 `-max-inflight-commands 512` + `semaphore.Weighted` 严格 FIFO 大包排空阻塞 + 单 batch 串行 2~3 次 account 往返 | `cmd/itchreplay/scheduler.go`、`batch.go`、`batch_ingest.go` | 即使第 1 小时吞吐 3,000 cmd/s，大包排空等待也将 p99 抬至 `0.91s ~ 1.5s` |
| **每 30m 延迟尖峰与超时** | 1C. 30m 快照在 `runWriter` 内同步拷贝并排序近 90 万元素，`snapshotBarrier` 在 76 MB 文件写盘前提前阻塞所有写入；叠加 MySQL 空闲连接断连重试 | `internal/account/durable/store.go`、`memory_state.go` | `05:06` p99 尖峰 `7.22s`，account 最大单批耗时 `85.15s`；8,486 条超时错误全部集中在 `1800s` 整数倍时刻 |
| **Top Market 挂单居高不下** | 2A. `-max-outstanding 32768` 被代码钳制为每 lane `512` 单（总上限放大 16 倍至 `523,776`） | `cmd/itchreplay/main.go` | Exchange 活跃挂单高达 `51.1 万 ~ 52.3 万` |
| **Top Market 稳定在 ~500 单** | 2B. 12,056 个标的按 `StockLocate % 1023` 共享 lane 配额，幂律分布下热门股通过轮转淘汰独占所在 lane 几乎全部 `512` 槽位 | `cmd/itchreplay/main.go`、`batch.go` | Top 12 市场全部长期钉在 `440 ~ 512` 单 |
| **部分热门市场 > 512 单** | 2C. 客户端 15s 超时放弃记账，但 UDS 服务端使用进程级 `s.ctx` 继续落单，产生无法撤单的孤儿挂单 | `cmd/itchreplay/batch.go`、`internal/persistence/ingest/uds.go` | `QQQ-USDT` 达 `521` 单、`NVDA-USDT` 达 `515` 单；结束时服务端比客户端多残留 15 张孤儿单 |
| **active coverage 持续上升不降** | 3A. 吞吐退化致 8h 仅回放 3,470 万条消息（`source_loops=0`），停留在 09:30 开盘脉冲后的早盘连续挂单期；3B. 冷门 lane 未达 512 淘汰线且不消费集合竞价 `Q` 等清盘消息；3C. 已淘汰订单的后续真实撤单被跳过（172.6 万次 `skipped`）；3D. 8h 到期 `DeadlineExceeded` 跳过了退出时的 `resetWorkers` | `cmd/itchreplay/main.go`、`worker.go`、`batch.go`、`observability.go` | `07:06 -> 10:36` 覆盖率从 `73.47%` 单调升至 `95.84% (11,554/12,056)`，结束后 `511,125` 张挂单原样冻结在内存中 |

---

## 一、为什么 Submission Latency p99 仍维持在秒级且随时间恶化？

### 1.1 8 小时吞吐与延迟退化轨迹

Prometheus 30 分钟步长采样显示，MySQL 异步投影始终保持追平（`04:30` 之后 `account_projection_lag = 0`），但前台吞吐与 account 批耗时却持续恶化：

| 时间 (CST) | 命令吞吐 (`cmd/s`) | Batch p50 (`ms`) | Batch p99 (`ms`) | Account 平均批耗时 (`ms`) | Projection Lag | Exchange 总挂单 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `02:46` (10m) | ~3,700 | ~30.0 | 956 | ~3.5 | ~1,025 | 89,802 |
| `03:36` (1h) | 2,994.9 | 87.8 | 1,541.8 | 23.3 | 910 | 139,956 |
| `04:36` (2h) | 1,173.4 | 305.3 | 2,158.4 | 89.6 | 0 | 207,321 |
| `05:06` (2.5h) | 703.2 | 258.7 | **7,224.2** | 105.4 | 0 | 217,601 |
| `06:06` (3.5h) | 1,268.7 | 276.0 | 2,261.0 | 72.2 | 132 | 523,183 |
| `07:36` (5h) | 624.8 | 451.2 | 2,483.9 | 159.6 | 0 | 515,117 |
| `08:36` (6h) | 486.3 | 571.5 | 2,477.5 | 200.1 | 0 | 513,558 |
| `09:36` (7h) | 462.7 | 588.2 | 3,702.3 | 209.4 | 0 | 514,115 |
| `10:36` (8h) | **423.3** | **751.9** | **4,154.1** | **226.6** | 11 | 511,825 |

`account_projection_lag = 0` 证明 **MySQL 已经不再是瓶颈**，真正的退化源在 `durable.Store` 内存单写者内部。

### 1.2 头号根因：`MemoryStore.SettleTrades` 全库深拷贝与无界幂等表

在 `internal/account/memory_store.go` 中，`SettleTrades` 为了实现批内某笔成交失败时的原子回滚，在每次调用开头无条件克隆整个 `MemoryStore`：

```go
func (s *MemoryStore) SettleTrades(
    ctx context.Context,
    settlements []TradeSettlement,
    createdAt int64,
) error {
    ...
    before := s.snapshotLocked()
    for _, settlement := range settlements {
        if err := s.settleTradeLocked(settlement, createdAt); err != nil {
            s.restoreLocked(before)
            return err
        }
    }
    return nil
}
```

`snapshotLocked()` 每次都会全量分配并复制 5 张哈希表：

1. `s.accounts`：`12,057` 个币种账户 + `12,057` 个新 `*Balance` 对象；
2. `s.reservations`：因问题 2A 膨胀至 **`512,000+` 条活跃冻结记录**；
3. `s.tradeSettlements`：**没有任何淘汰机制**，累计 `367,744` 笔成交全部永久驻留内存；
4. `s.settlements` 与 `s.operations`。

`08:39` CPU profile（`app-cpu-720.pprof`，10s 采样共 `24.90s` CPU）与 `09:40` Heap profile（`app-heap-840.pprof`）直接证实：

```text
CPU 分布（app-cpu-720.pprof）：
  54.50% (13.57s)  runtime.gcBgMarkWorker
  38.67% ( 9.63s)  (*MemoryStore).SettleTrades -> (*MemoryStore).snapshotLocked
   2.05% ( 0.51s)  mysql.(*AccountBatchStore).executeDatabaseBatch

累计堆分配（app-heap-840.pprof，总计 6.21 TB）：
  95.30% (5.92 TB) (*MemoryStore).snapshotLocked
   0.74% (45.8 GB) sequencer.New.func1
   0.61% (37.7 GB) (*Exchange).AppendBatch
```

单线程 `durable.Store.runWriter` 在 10 秒墙钟时间内有 **9.63 秒（96.3%）都在执行 `snapshotLocked` 哈希表拷贝**，单进程累计触发 **17,870 次 GC（平均每 1.61 秒一次）**，Go 进程 `MaxRSS` 顶满 `2.02 GiB`（贴着 `GOMEMLIMIT=2GiB` 持续触发分配器 GC Assist）。

### 1.3 开环满载下的 FIFO 信号量队头阻塞与多轮串行往返

即使在第 1 小时 `snapshotLocked` 尚未恶化、吞吐达 `3,000+ cmd/s` 时，p99 仍在 `0.9s ~ 1.5s`：

1. **FIFO 带权信号量排空效应**：`itchreplay` 使用 `semaphore.NewWeighted(512)` 控制全局在途命令数。`-batch-size 256` 限制的是 **ITCH 消息条数**，当热门股触发 `Evict + Add` 或 `Replace` 时，1 条消息展开为 **2 条命令**，单批 `weight` 可达 `256 ~ 512`。`semaphore.Weighted` 按严格 FIFO 唤醒：一旦队头排了一个 `weight=400` 的大包，后续所有 `weight=1~10` 的小包都必须停发，直到在途 400 条命令排空。
2. **单次 `AppendBatch` 仍需 2~3 次串行 Account 队列往返**：`AppendBatch` 依次同步等待 `ReserveBatch` -> `Sequencer.SubmitBatch` -> `ReleaseReservations`（撤单）-> `SettleTrades`（成交）。当 account writer 单批耗时升至 `200+ ms` 且队列深度为 `10~40` 时，单次 `AppendBatch` 跨 3 轮排队的尾延迟直接升至 `2.5s ~ 4.2s`。

### 1.4 30 分钟快照屏障与 MySQL 空闲连接超时

1. **快照写盘期间阻塞前台提交**：`durable.Store` 每 30 分钟触发一次快照。`handleSnapshot` 先在 `runWriter` 线程内同步执行 `ExportState()`（拷贝并对 51 万条 reservation + 36 万条 tradeSettlement 做 `sort.Slice`），随后 `captureAndPublishSnapshot` **先设置 `s.snapshotBarrier.Store(snapshot.WALIndex)` 阻塞所有 `submit()`，再去编码并 `fsync` 76 MB 的 `snapshot.gob`**。
2. **整点 MySQL 连接失效**：`journal-app.log` 在 `03:00`、`04:01`、`05:02` 连续记录 17 次 `projection stopped at index ...: invalid connection`（连接池空闲连接被回收或受 `5s` 读写超时影响），`runProjector` 每次出错休眠 `1s` 重建 follower，若恰好与快照屏障或高水位重叠，便制造了 `05:06` 的 `7.22s` p99 尖峰与 `85.15s` 最大批耗时，也导致 `itchreplay` 的 `8,486` 条超时错误全部出现在 `1800s`（30 分钟）的整数倍边界。

---

## 二、为什么 Top Market Order Concentration 挂单数居高不下？

### 2.1 `-max-outstanding` 被每 Lane 下限放大了 16 倍

`cmd/itchreplay/main.go:180-186` 中存在一条针对少 worker 场景遗留的下限钳制：

```go
cfg.maxOutstandingPerWorker = (cfg.maxOutstanding + cfg.workers - 1) / cfg.workers // (32768 + 1022) / 1023 = 33
if cfg.maxOutstanding >= 512 && cfg.maxOutstandingPerWorker < 512 {
    cfg.maxOutstandingPerWorker = 512
}
```

在 `-workers 1023 -max-outstanding 32768` 配置下，每 lane 配额被强制从 `33` 抬升到 **`512`**，系统实际允许的总活跃挂单上限变成了 **`1023 × 512 = 523,776`**（实测峰值 `523,294` 单）。这不仅直接抬高了每个头部市场的挂单基数，也是导致问题 1.2 中 `s.reservations` 膨胀到 51 万条的直接诱因。

### 2.2 幂律流量在共享 Lane 内的配额垄断

`12,056` 个交易对通过 `int(message.StockLocate) % 1023` 静态哈希到 `1,023` 个 lane（每 lane 约 11.8 个市场），而淘汰逻辑 `planEviction()` 是**按 lane 轮转淘汰**而非按市场限额。

由于 NASDAQ 头部标的（`NVDA`、`TQQQ`、`QQQ`、`AMZN`、`TSLA`、`AVGO` 等）的委托量远超同 lane 的其余 11 只冷门股，一旦所在 lane 填满 `512` 单，后续每次淘汰旧单后填入的新单几乎都属于该热门标的。稳态下，每个含头部标的的 lane 都会收敛为该标的独占 **`440 ~ 512` 单**，因此在整个 8 小时窗口内，`topk(12, crypto_exchange_market_active_orders)` 始终维持在 `438 ~ 521` 单之间。

### 2.3 客户端超时与服务端 `s.ctx` 不一致导致孤儿挂单突破 512

当 `itchreplay` 在 `submitBatch` 中等待满 `requestTimeout`（15s）超时返回错误时，不会执行 `applyBatchActions`，新生成的 `OrderID` 不会写入本地 `w.orders`；但服务端 `internal/persistence/ingest/uds.go:171` 调用 `batchAppender.AppendBatch(s.ctx, payloads)` 使用的是服务端常驻 `s.ctx`，并未随客户端断开而取消。

这些批次最终在 Exchange 侧成功落入订单簿，但 `itchreplay` 已丢失其引用，永远无法对其发起撤单或容量淘汰，造成部分市场活跃挂单超过单 lane 上限 `512`（例如 `07:06` 时 `QQQ-USDT = 521`、`LRCX-USDT = 517`、`NVDA-USDT = 515`；结束时服务端挂单 `511,125` 多于客户端 `511,110`）。

---

## 三、为什么 `active coverage` 持续单调增长且重放结束后不回落？

`NASDAQ Market Participation` 面板的 `active coverage %` 定义为 `(crypto_exchange_market_active / 12056) * 100`，其中任何 `ActiveOrderCount() >= 1` 的订单簿即计为 1 个活跃市场（`internal/gateway/http/observability.go:49-51`）。

其 8 小时轨迹（盘前升至 `99.98%` -> `06:06~07:06` 开盘脉冲跌至 `73.47%` -> **`07:06~10:36` 连续 3.5 小时单调攀升至 `95.84%`** -> `10:36` 结束后永久定格在 `95.84%`）由四个原因共同造成：

1. **吞吐退化导致 8 小时未跑完单日文件（`source_loops = 0`），始终处于早盘连续挂单期**
   - 8 小时共消费 `34,703,106` 条 ITCH 消息，`06:06~07:06`（约第 2,200 万~2,710 万条消息）恰好对应 **09:30 ET 开盘高频脉冲**：热门股瞬间涌入大量委托，将同 lane 冷门股的盘前挂单挤出淘汰，活跃市场数从 `12,012` 跌至 `8,857 (73.47%)`。
   - `07:06` 之后进入早盘常规交易期，由于系统吞吐已退化到 `420 ~ 620 cmd/s`，最后 3.5 小时总共只推进了 760 万条消息。在此期间，数千只中小盘股陆续挂出至少 1 张早盘 GTC 限价单，使其重新变为 `ActiveOrders >= 1`，覆盖率因此一路单调爬升至 `11,554 (95.84%)`，远未推进到收盘撤单或文件 `EOF` 重置。
2. **冷门 Lane 不触发淘汰 + ITCH 非逐笔清盘消息未建模**
   - 不含热门股的 lane 总挂单达不到 `512`，不会触发 `planEviction()`；同时 `itchreplay` 仅解析 `A/F/E/C/X/D/U`，未处理集合竞价撮合（`Q`）、停牌或系统级清盘消息，真实市场中在开盘/收盘竞价成交消亡的委托在本地会作为 GTC 单持续驻留。
3. **容量淘汰引起的生命周期漂移使后续真实撤单失效**
   - 当旧单被 `planEviction()` 提前从 `w.orders` 移除并撤单后，后续 ITCH 数据流中针对该 `OrderRef` 的真实 `Delete / Cancel / Execute` 到达时，`batchPlanner.lookup` 查无此单直接记为 `skipped`（全程累计 **`1,725,994` 次 `skipped`**），不再产生净撤单，使活跃挂单总数长期锁死在容量上限。
4. **`-duration 8h` 到期退出时遗漏了 `resetWorkers` 清场**
   - `cmd/itchreplay/main.go:285-291`：
     ```go
     if runCtx.Err() == nil {
         _ = resetWorkers(context.Background(), workers, scheduler, state)
     }
     ```
   - 当 `-duration 8h` 正常走完时，`runCtx.Err()` 为 `context.DeadlineExceeded`（非 `nil`），因此直接跳过了 `resetWorkers`，导致 `511,125` 张挂单与 `95.84%` 活跃覆盖率在重放停止后一直保留在 Exchange 中。

---

## 四、修复方案

按收益与优先级划分为四个独立改动项（遵循 `AGENTS.md`，每项从 `main` 或目标集成分支切独立 `feat/*` 工作树验证）：

### 修复 1：消除 `MemoryStore.SettleTrades` 全库拷贝并为幂等表加上界（最高优先级）

1. **两阶段无拷贝预校验（或局部 Undo Log）替代 `snapshotLocked()`**：
   - 在 `MemoryStore.SettleTrades` 中先遍历 `settlements`，在局部小 map（容量 `<= 4 * len(settlements)`）中累加校验：
     - `settlement.Reference` 是否与已有记录冲突；
     - 涉及的 `reservationID` 是否存在、归属币种匹配且累计扣减不超过 `remaining`；
     - 涉及的 `accountKey` 是否存在且累计 `frozen` 扣减 / `available` 增加不越界。
   - 预校验全部通过后，再原地修改 `s.reservations`、`s.accounts` 与 `s.tradeSettlements`。由于原地修改前已排除所有业务错误，**完全不需要回滚快照**，单次 `SettleTrades` 的时间与空间复杂度从 $O(\text{全库 90 万元素})$ 降为 $O(\text{本批成交笔数})$（通常 1~20 笔，零大对象分配）。
2. **限制内存幂等状态窗口大小**：
   - 为 `MemoryStore` 的 `tradeSettlements`、`settlements`、`operations` 引入固定容量的 FIFO 环形索引（例如默认保留最近 `65,536` 或 `131,072` 条幂等键，超出后按插入顺序淘汰最旧键；历史持久化幂等仍由 MySQL 唯一索引兜底）。这样 8 小时乃至数天长稳测试中，`MemoryStore` 内存与 `snapshot.gob` 体积均严格有界。

### 修复 2：解耦 Account 30m 快照落盘屏障与连接池超时

1. **缩短 `runWriter` 快照停顿与 `snapshotBarrier` 窗口**：
   - `handleSnapshot` 在 `runWriter` 协程上只做平铺切片拷贝（不做 `sort.Slice`），将排序与 `gob` 序列化、`fsync` 放到 `runSnapshotter` 后台协程执行；
   - **不要在 `writeSnapshot` 写盘期间打开 `snapshotBarrier`**：仅在快照文件已成功落盘且准备 `truncateThrough(snapshot.WALIndex)` 前，若 `projectedIndex < snapshot.WALIndex` 才等待投影追平（常态 `projection_lag = 0` 时几乎零等待）。
2. **加固 MySQL 投影连接稳定性**：
   - 将 MySQL 连接池 `ConnMaxIdleTime` 设为显著低于服务端 `wait_timeout`（如 `2m`），并将投影库 DSN 的 `readTimeout` / `writeTimeout` 从 `5s` 提高到 `15s ~ 30s`；对 `driver.ErrBadConn` / `invalid connection` 在连接池层或 `withTransaction` 内立即换新连接重试，避免 `runProjector` 盲等 `1s`。

### 修复 3：修正 `itchreplay` 挂单容量钳制、单市场公平性与超时/退出生命周期

1. **恢复 `-max-outstanding` 真实语义并增加单市场挂单上限**：
   - 移除 `cmd/itchreplay/main.go:184-186` 中 `maxOutstandingPerWorker < 512` 时强行抬至 `512` 的钳制；
   - 新增 `-max-outstanding-per-market`（例如默认 `64` 或 `128`），在 `batchPlanner` 中同时检查单市场活跃挂单数与单 lane 挂单数：当某热门市场达到单市场上限时，**只淘汰该热门市场自身的旧挂单**，不再挤占同 lane 冷门市场的挂单，同时防止单市场在 `Top Market Order Concentration` 中堆积 500+ 单。
2. **修复到期清场与超时孤儿单**：
   - 在 `cmd/itchreplay/main.go` 退出清理中增加 `-cleanup-on-exit`（默认 `true`）：当 `runCtx.Err() == nil || errors.Is(runCtx.Err(), context.DeadlineExceeded)` 时，使用独立的 `context.WithTimeout(context.Background(), 30*time.Second)` 执行 `resetWorkers`（若压测希望保留终态快照供排查，可显式关闭该开关）；
   - 在 UDS v2 请求帧头携带客户端剩余超时毫秒数（或服务端检测连接对端关闭），使 `ingest.Server` 用带 deadline 的 `reqCtx` 调用 `AppendBatch`，防止客户端已超时丢弃的批次在服务端继续落单成孤儿单。

### 修复 4：按命令数封顶切批，消除 `semaphore.Weighted` 大包队头阻塞

- 在 `worker.processQueuedBatch` / `batchPlanner` 中按**展开后的 Exchange 命令数**（如 `maxBatchCommands = 128`）封顶切批，保证单批申请的 semaphore `weight` 远小于 `-max-inflight-commands`（例如 `weight <= 128` vs `maxInflight = 512~1024`），避免单个大包排空整条流水线；
- 同时核对 `deploy/systemd/crypto-exchange-itchreplay.service` 中的 `-speed` 参数，按压测目标明确统一为 `100000`（过载压测）或阶梯速率（寻找延迟拐点）。

---

## 五、线性一致性与验证标准

- **线性化点不变**：修复 1 的两阶段预校验在 `durable.Store.runWriter` 单线程内完成，成交结算的线性化点仍是 account WAL `fdatasync` 后的 `MemoryStore` 原子 apply，业务错误与成功结果与旧实现逐笔等价。
- **必跑验证**：
  1. 单元测试：`TestMemoryStoreSettleTradesRollbackEquivalence`（验证预校验在任一笔成交冲突/余额不足时零副作用返回相同错误，且 `testing.AllocsPerRun` 不随 `reservations` 规模增长）、`TestMemoryStoreBoundedSettlementHistory`、`TestReplayMaxOutstandingRespectedWith1023Workers`；
  2. 竞态检查：`go test -race -count=1 ./...` 与 `go vet ./...`；
  3. 基准测试与 Profile：在 `500,000` 活跃 `reservations` 背景下对 `SettleTrades` 跑 `go test -bench=. -benchmem -cpuprofile=... -memprofile=...`，确认 `allocs/op` 与耗时为 $O(\text{batch})$ 常数级，`snapshotLocked` 从 CPU/Heap profile 中彻底消失；
  4. 长稳回归：在 `staging` / soak 环境验证吞吐不随运行小时数衰减，`process_resident_memory_bytes` 稳定在 `GOMEMLIMIT` 以下，`Top Market Order Concentration` 受控于单市场配额。
