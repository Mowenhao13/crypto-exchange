# 2026-12-18 Hertz Gateway Phase 4 全量 NASDAQ ITCH 5.0 性能压测与瓶颈诊断报告

## 1. 测试背景与环境排查

### 1.1 前置排查结论

1. **`/data/crypto-exchange-data/nasdaq-multisymbol-soak` 状态排查**：
   - 检查 `lsblk` 与 `/etc/fstab` 确认 `/data` 挂载在根分区 `/dev/sda2`（915 GiB，剩余 800+ GiB），不存在磁盘未挂载或权限不可读问题；该目录此前尚未在本机生成。
   - 完整 4.5 GiB ITCH 数据源位于 `/home/halllo/S112825-v50.txt.gz`（`4,735,308,661` 字节，完整 `343,399,559` 条消息；另 `/home/halllo/crypto-exchange-data/S112825-v50.txt.gz` 仅 2.6 GiB 为不完整副本，本次未使用）。
   - 已使用 `feat/hertz-gateway`（`d78230c`）编译的工具重新生成标准系统资产至 `/data/crypto-exchange-data/nasdaq-multisymbol-soak/`：
     - `markets.list`：`12,056` 个交易对（耗时 `71.00s`）
     - `partition-plan.json`：32 分区 `peak-1s-lpt-v1`，绑核 `CPU 0..31`（耗时 `74.36s`）
     - `prepartitioned/`：32 份预分区文件 + `manifest.json`，消息总数校验 `jq '.partition_messages | add' == 343,399,559`（耗时 `83.69s`）。
2. **前序 `~7K cmd/s` 异常原因复盘（`run-cap262k-20261218T012123Z`）**：
   - 检查 `/tmp/crypto-exchange-hertz-phase4/replay/run-cap262k-20261218T012123Z/itch-replay.log` 首行确认，前次运行未启用 `-partition-plan`、`-prepartition-dir`、`-all-symbols` 与 `-markets-file`，导致退化为 `workers=1, partitions=1, markets=["ETH","BTC"], max_inflight_commands=1024, max_batch_commands=64, batch_delay=10ms`，平均速率仅 `6,957 cmd/s`。

### 1.2 本次测试配置（切回系统满血 32 核配置）

- **被测代码**：工作树 `/home/halllo/projects/crypto-exchange-worktrees/hertz-gateway`，分支 `feat/hertz-gateway`，提交 `d78230c`（Phase 4 完整迁移至 Hertz 并清除 `echo/v4`）。
- **宿主机**：32 vCPU（NUMA 0: CPU 0–31），30 GiB RAM（Swap 0），Ubuntu Linux，`go1.26.12 linux/amd64`，`ulimit -n 200000`。
- **回放规则（遵循 `AGENTS.md`）**：`-loop=false -cleanup-on-exit`，严格单轮从文件起点读至 EOF 并自动清理退出。
- **Exchange 关键参数**：
  - `EXCHANGE_PERSISTENCE_SHARDS=32`、`EXCHANGE_PARTITION_PLAN=.../partition-plan.json`、`EXCHANGE_MARKETS_FILE=.../markets.list`
  - `EXCHANGE_SEQUENCER_REQUEST_QUEUE_DEPTH=262144`、`EXCHANGE_SEQUENCER_MAX_IN_FLIGHT=262144`、`EXCHANGE_SEQUENCER_APPLY_SHARDS=32`
  - `EXCHANGE_SEQUENCER_MAX_BATCH=8192`、`EXCHANGE_SEQUENCER_MAX_DELAY=1ms`、`EXCHANGE_SEQUENCER_COMMIT_DELAY=500us`
  - `EXCHANGE_ACCOUNT_BALANCE_PROJECTION_INTERVAL=100ms`、`EXCHANGE_PRIVATE_DATA_ENABLED=false`、`EXCHANGE_SOAK_DISABLE_MYSQL_CONSUMER=true`
  - `EXCHANGE_SOAK_USER_START_ID=2000`、`EXCHANGE_SOAK_USER_COUNT=1`、`EXCHANGE_DEMO_ACCOUNT_BALANCE=9000000000000000000`
  - `GOGC=200`、`GOMEMLIMIT=16GiB`
  - 监控暴露 `0.0.0.0:39090` / `0.0.0.0:39091`，已实时接入 k3s Prometheus（`:30900`）与 Grafana。
- **Replay 关键参数**：
  - `-pin-cpus -partition-plan ... -prepartition-dir ... -all-symbols -markets-file ... -user-ids 2000`
  - `-queue-depth 262144 -batch-size 512 -max-batch-commands 512 -batch-delay 1ms -max-inflight-commands 65536 -adaptive-rate=false`
- **Run ID**：`hertz-phase4-full-20261218T045804Z`（原始目录保留于 `/data/crypto-exchange-data/nasdaq-multisymbol-soak/runs/hertz-phase4-full-20261218T045804Z`）。

---

## 2. 核心指标对比（vs 2026-12-16 Echo 500K 基线 & 前序 1-Worker 误配）

| 指标 | 前序 1-Worker 误配 (`run-cap262k`) | 2026-12-16 Echo 基线 R1 (`500K` 限流) | 2026-12-16 Echo 基线 R2 (无限流) | **本次 Hertz Phase 4 (`d78230c`, 无限流)** | 相对 Echo R2 变化 |
| --- | ---: | ---: | ---: | ---: | --- |
| **有效 Worker / 分区数** | `1` | `32` (绑核) | `32` (绑核) | **`32` (绑核)** | 一致 |
| **总耗时（至 EOF）** | `11,272.3 s`（未读完停止） | `849.06 s` (14m09s) | `726.84 s` (12m07s) | **`1,206.11 s`** (20m06s) | **慢 +65.9%** |
| **读取消息数** | `70,342,529` (20.5%) | `343,399,559` (100%) | `343,399,559` (100%) | **`343,399,559` (100%)** | 全文件 EOF 完成 |
| **提交命令数 (`commands`)** | `78,424,809` | `322,850,007` | `326,262,483` | **`327,038,705`** | 一致 |
| **成交执行 (`executions`)** | `1,066,453` | `6,435,194` | `6,437,766` | **`6,456,898`** | 一致 |
| **前 30s 峰值均速** | `~13,000 cmd/s` | `500,000 cmd/s` | `788,463 cmd/s` | **`638,489 cmd/s`** | **-19.0%** |
| **前 8 分钟均速** | `~7,200 cmd/s` | `~500,000 cmd/s` | `622,392 cmd/s` | **`431,689 cmd/s`** | **-30.6%** |
| **全程均速（含尾部）** | `6,957 cmd/s` | `380,246 cmd/s` | `448,876 cmd/s` | **`271,152 cmd/s`** | **-39.6%**（相对误配 +38.9x） |
| **过载重试 (`overload_retries`)** | `0` | `82` | `395` | **`510`** | 均在 240s 洪峰重试成功 |
| **失败错误 (`errors`)** | `0` | `0` | `398` | **`0`** | **消除全部 398 次失败** |
| **批延迟 P50 / P99 / Max（终值）** | `12.31 / 24.33 / 37.55 ms` | `8.46 / 14.73 / 72.08 ms` | `8.40 / 14.51 / 66.71 ms` | **`9.97 / 30.82 / 68.73 ms`** | **P99 翻倍（中段峰值 83.9 ms）** |
| **残留活跃挂单 (`live_orders`)** | `0` | `0` | `0` | **`0`** | 全部清理干净 |
| **Process RSS（终值）** | — | `2.89 GiB` | `2.90 GiB` | **`3.49 GiB`** (`3,750,903,808 B`) | **+20.3%** |
| **Go Heap Used (`other`)** | — | `2.89 GiB` | `2.91 GiB` | **`3.50 GiB`** (`3,762,010,040 B`) | **+20.3%** |
| **Go Live Heap (`pprof inuse`)** | — | — | — | **`1.02 GiB`** (`1,042.74 MB`) | RSS 约 3.4x live heap |
| **Go GC Goal** | — | `2.78 GiB` | `2.75 GiB` | **`2.99 GiB`** (`3,207,150,220 B`) | `GOGC=200` |
| **累计堆分配字节** | — | `126.53 GiB` (`~421 B/cmd`) | `119.18 GiB` (`~392 B/cmd`) | **`7,410.6 GiB` (`7.24 TiB` / `24,331 B/cmd`)** | **暴增 62.2 倍！** |
| **累计堆分配次数** | — | `1.375 × 10⁹` (`4.3/cmd`) | `1.373 × 10⁹` (`4.2/cmd`) | **`1.660 × 10¹¹` (`507.6/cmd`)** | **暴增 120.9 倍！** |
| **CPU 总核时** | — | `1,683.18 s` (~2.0 核) | `1,708.58 s` (~2.35 核) | **`19,912.06 s`** (**~16.51 核均耗**) | **暴增 11.65 倍！** |
| **Goroutines / Open FDs** | — | `318` / — | `318` / — | **`352`**（终态 310）/ **`247` FDs** | 无协程/FD 泄漏 |
| **磁盘 WAL + Outbox 写入** | — | `42 GiB + 1.3 GiB` | `43 GiB + 1.3 GiB` | **`43 GiB + 1.3 GiB`** | 一致，0 积压 |

### 全程吞吐与延迟时间线（`status.jsonl`）

| 时间点 | 进度（消息数 / %） | 累计命令数 | 累计均速 (cmd/s) | P50 (ms) | P99 (ms) | Max (ms) | 过载重试 / 错误 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `30s` | `28.87M` (8.4%) | `19.17M` | `638,489` | `21.76` | `40.23` | `52.22` | `0 / 0` |
| `60s` | `46.93M` (13.7%) | `34.34M` | `572,017` | `23.27` | `43.30` | `87.78` | `0 / 0` |
| `120s` | `73.51M` (21.4%) | `61.69M` | `513,974` | `23.19` | `83.91` | `127.84` | `0 / 0` |
| `240s` | `129.60M` (37.7%) | `115.65M` | `481,831` | `25.38` | `83.49` | `122.40` | `510 / 0` |
| `480s` | `221.70M` (64.6%) | `207.22M` | `431,689` | `29.15` | `63.09` | `92.10` | `510 / 0` |
| `600s` | `261.29M` (76.1%) | `245.30M` | `408,818` | `28.45` | `63.15` | `90.17` | `510 / 0` |
| `900s` | `331.63M` (96.6%) | `313.97M` | `348,850` | `14.23` | `31.91` | `71.45` | `510 / 0` |
| `1206s` (EOF) | `343.40M` (100%) | `327.04M` | `271,152` | `9.97` | `30.82` | `68.73` | `510 / 0` |

---

## 3. 满载期间 Hertz HTTP Gateway 实测表现

在回放 ~500K cmd/s 满载（12,056 市场同时撮合 + 20 核 CPU 繁忙）期间，对 Hertz HTTP 端口 `127.0.0.1:3002` 进行 5 类接口各 50 次实时探测（原始结果见 `hertz-http-under-load.json`）：

| 接口 | 状态码 | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) | 平均响应大小 |
| :--- | :---: | ---: | ---: | ---: | ---: | ---: |
| `GET /readyz` | `200` (50/50) | `0.376` | `1.812` | `21.237` | `21.237` | `6 B` |
| `GET /market/AAPL-USDT/snapshot?depth=20` | `200` (50/50) | `0.467` | `1.876` | `1.972` | `1.972` | `5,965 B` |
| `GET /market/NVDA-USDT/snapshot?depth=20` | `200` (50/50) | `0.429` | `1.049` | `1.451` | `1.451` | `6,004 B` |
| `GET /book/AAPL-USDT` | `200` (50/50) | `0.719` | `2.697` | `5.841` | `5.841` | `44,287 B` |
| `GET /trades/AAPL-USDT` | `200` (50/50) | `0.381` | `1.379` | `2.603` | `2.603` | `2 B` |

**结论**：Hertz HTTP 网关层本身在极限回放负载下仍保持亚毫秒级 P50（`0.38–0.72 ms`）与 100% 200 OK，**本次全链路吞吐下滑并非由 Hertz 框架替换 Echo 引起**。

---

## 4. 重大性能回退根因分析（CPU、内存碎片、GC 与索引负担）

### 4.1 根因锁定：Phase 3 引入的 `marketdata.(*marketAggregator).publishLocked` 写热路径无节流全量序列化

中段 30s CPU Profile（`exchange-cpu-mid-30s.pprof`，总采样 `610.82s` / `20.36 核`）与终态 Heap Profile（`exchange-heap-final.pprof`）给出了决定性证据：

1. **CPU 消耗分布**：
   - `marketdata.(*Aggregator).Apply` → **`marketdata.(*marketAggregator).publishLocked`**：**`70.40%` CPU**（`430.00s / 610.82s`，折合持续烧掉 **~14.3 个 CPU 核心**！）
     - 其中 `Snapshot.Wire()` 占 `53.57%`，`fixedpoint.FormatInt64`（内部频繁分配 `math/big.Int` 并执行 `math/big.nat.itoa`）占 `40.49%`，`sonic.Marshal` 占 `12.02%`，仅由 `publishLocked` 触发的 `runtime.mallocgc` 就占了 **`21.65%` 总 CPU**！
   - 反观整个交易与持久化主链路合计仅占不到 `10%` CPU：
     - UDS 批量接入 `Exchange.AppendBatchInto`：`4.38%`
     - `Sequencer.runApplyCoordinator` + `marketApplyWorker` + 撮合引擎：`3.21%`
     - 32 分片 WAL `commitWriteGroup`：`1.88%`
2. **内存分配与内存碎片分析**：
   - 终态 `alloc_space` 总计 `7,408.39 GB`（`7.24 TiB`），其中 **`publishLocked` 独占 `7,124.19 GB`（`96.16%`）**！
   - 终态 `alloc_objects` 总计 `166.04 亿` × 10（`166,037,499,297` 次对象分配），其中 **`publishLocked` 独占 `164.75 亿` × 10（`99.23%`）**！
     - `bytedance/gopkg/lang/dirtmake.Bytes`（Sonic 缓冲）：`2,619.31 GB`（`35.36%`）
     - `marketdata.wireLevels`：`1,831.64 GB`（`24.72%`）
     - `fixedpoint.FormatInt64`（`math/big.NewInt` + `nat.itoa`）：`1,706.45 GB`（`23.03%`）
     - `marketdata.wireCandles`：`1,692.76 GB`（`22.85%`）
     - 核心交易路径（`sequencer` `83.05 GB` + `AppendBatchInto` `38.51 GB` + `Kafka Dispatcher` `49.66 GB`）合计仅 `~171 GB`，与 2026-12-16 基线量级一致。
   - **内存碎片与 GC 压力**：终态 `inuse_space` 活跃对象仅 **`1.02 GiB`**（`orderArena` `338 MB`、`Kafka Dispatcher` `80 MB`、MPSC/SPSC Ring `125 MB`、`marketState` `70 MB`），而 `RSS` 达 **`3.49 GiB`**、`go_memory_used_bytes` 达 **`3.50 GiB`**（`~2.48 GiB` 为 GC 并发标记余量与高频 `~6 GiB/s` 短命分配导致的 span 碎片）。虽然 `GOGC=200` + `GOMEMLIMIT=16GiB` 避免了 OOM 和崩溃，但持续 GC 扫描（`runtime.scanObject` + `tryDeferToSpanScan` 合计 `6.5%` CPU）和 `mallocgc`（`22.36%` CPU）显著推高了批处理 P99 延迟（从 `14.5 ms` 升至 `43–84 ms`）。
3. **索引负担分析**：
   - 撮合引擎侧哈希索引查找 `internal/runtime/maps.ctrlGroup.matchH2` + `mapaccess2_fast64` 仅占 `2.38%` CPU，非常轻量；
   - 行情侧 `priceBook.levels` 遍历 Treap 在 `publishLocked` 每次调用时重复执行，累计占用 `161.90 GB` 切片分配和 `1.20%` flat CPU，本质上也是高频重复调用 `publishLocked` 放大了索引遍历开销。
4. **代码精确位置**：
   - `source/backend-final/internal/marketdata/aggregator.go:204`（commit `061be47` 引入）：
     ```go
     marketState.publishLocked(a.options.DefaultDepth)
     if !emit {
         marketState.mu.Unlock()
         return true, nil
     }
     ```
   - 该行在 `Apply()` 每次处理**单条**订单或成交事件时（50 万次/秒），即使既无 REST 查询也无 WS 订阅，都会同步执行全量 20 档盘口 + 120 根 K 线构建、400+ 次 `math/big` 格式化和 `sonic.Marshal`，导致 32 个 `market-data` 消费协程满载并通过 SPSC 队列反向背压撮合核心；同时在结尾单分区长尾阶段（最后 300s）直接将单分区处理上限腰斩，拉长总耗时至 `1,206s`。

### 4.2 本次配置调优验证到的正向收益

- 将 `EXCHANGE_SEQUENCER_REQUEST_QUEUE_DEPTH` 和 `EXCHANGE_SEQUENCER_MAX_IN_FLIGHT` 从 `131,072` 提升至 `262,144` 后，无限流满载全文件 `3.27 亿` 命令实现了 **`0 errors`**（2026-12-16 无限流基线为 `398 errors`），510 次微突发过载重试全部成功恢复，WAL / Account Projection / Kafka Outbox 终态积压全部归 `0`。

---

## 5. 优化建议与下一步行动

1. **P0（立竿见影，预计吞吐反超 500K 基线、CPU 降 80%+、堆分配降 95%+）**：改造 `marketdata.(*Aggregator)` 的 `PublishedSnapshot` 为**“写时原子脏标 + 读时按需/节流构建”**：
   - `Apply()` 热路径仅执行 `marketState.dirty.Store(true)`（零分配、~1 ns），彻底移出 `publishLocked()`；
   - `PublishedSnapshot(market)` 在 `!dirty.Load()` 时保持零锁原子读；仅当 `dirty == true`（且距上次构建超过可配节流窗口如 `20–50ms`，或强制实时模式）时在读路径按需构建并 `published.Store(next)`；
   - 冷市场和无读流量的 12,056 市场零快照序列化开销，热门市场高频 REST 查询下每市场每秒最多编码 20–50 次。
2. **P1（进一步消除 `fixedpoint.FormatInt64` 分配）**：将 `internal/fixedpoint.FormatInt64` 从 `math/big.Int` 改为纯 `int64` / `strconv.AppendInt` 栈缓冲小数点插入，可将单次快照构建 CPU 再降一个量级。
3. **验证闭环**：修复 P0 后，按完全相同的 32 核满血配置再跑一轮 `-loop=false` 完整 ITCH 回放，对比验证是否达到并超越 `450K–550K+ cmd/s` 全程均速与 `~120 GiB` 低分配基线。

---

## 6. 修复实施与复测全量对比（突破 542K cmd/s 历史新高）

### 6.1 修复内容（工作树 `/home/halllo/projects/crypto-exchange-worktrees/hertz-gateway`）

1. **P0 — `internal/marketdata/aggregator.go`**：
   - 移除 `Seed()` 与 `Apply()` 写热路径上的同步 `publishLocked()` 调用；改为在 `marketAggregator` 维护单调原子版本号 `version atomic.Uint64`，写路径仅执行一次 `version.Add(1)`（零分配、~1 ns）。
   - `PublishedSnapshot(market)` 采用“无锁快路径（`published.Load()` 且 `stateVersion == version`）+ `publishMu` 互斥按需刷新”；刷新时仅在拷贝轻量 `Snapshot` 结构期间短暂持 `mu.RLock()`，将 `Wire()` 格式化与 `sonic.Marshal()` 移至读锁之外，避免阻塞撮合行情写者。
2. **P1 — `internal/fixedpoint/fixedpoint.go`**：
   - 重写 `FormatInt64`：彻底移除 `math/big.Int` 与循环字符串拼接，改用 `uint64` 无符号幅度计算（安全处理 `math.MinInt64`）+ 栈上固定数组 `[48]byte` 单次构造，消除 `big.NewInt` 与 `nat.itoa` 堆分配。
3. **测试验证**：新增 `TestFormatInt64EdgeCases` 与 `PublishedSnapshot` 缓存复用/写后失效刷新用例，`go test -race -count=1 ./internal/fixedpoint/... ./internal/marketdata/... ./internal/gateway/...` 全部通过。

### 6.2 修复前后 vs 2026-12-16 Echo 基线全量对比（同一 32 核满载配置，`-loop=false` 至 EOF）

- **复测 Run ID**：`hertz-phase4-postfix-20261218T054555Z`（保留于 `/data/crypto-exchange-data/nasdaq-multisymbol-soak/runs/hertz-phase4-postfix-20261218T054555Z`）

| 指标 | 2026-12-16 Echo R2 (无限流) | Phase 4 修复前 (`d78230c`) | **Phase 4 修复后 (P0+P1)** | 修复后 vs 修复前 | 修复后 vs Echo R2 |
| --- | ---: | ---: | ---: | ---: | ---: |
| **总耗时（100% EOF）** | `726.84 s` (12m07s) | `1,206.11 s` (20m06s) | **`605.20 s` (10m05s)** | **-49.8% (2.00x 提速)** | **-16.7% (-2m02s)** |
| **读取消息数** | `343,399,559` (100%) | `343,399,559` (100%) | **`343,399,559` (100%)** | 一致 | 一致 |
| **提交命令数** | `326,262,483` | `327,038,705` | **`328,151,266`** | 一致 | 一致 |
| **成交执行 (`executions`)** | `6,437,766` | `6,456,898` | **`6,475,399`** | 一致 | 一致 |
| **前 30s 峰值均速** | `788,463 cmd/s` | `638,489 cmd/s` | **`818,144 cmd/s`** | **+28.1%** | **+3.8%** |
| **前 8 分钟均速** | `622,392 cmd/s` | `431,689 cmd/s` | **`643,567 cmd/s`** (已完成 94.9%) | **+49.1%** | **+3.4%** |
| **全程均速（含单分区尾部）** | `448,876 cmd/s` | `271,152 cmd/s` | **`542,220 cmd/s`** | **+100.0%** | **+20.8%（破 500K 记录）** |
| **过载重试 (`overload_retries`)** | `395` | `510` | **`46`** | **-91.0%** | **-88.4%** |
| **失败错误 (`errors`)** | `398` | `0` | **`0`** | 维持 0 错误 | **消除全部 398 次失败** |
| **批延迟 P50 / P99 / Max（终值）** | `8.40 / 14.51 / 66.71 ms` | `9.97 / 30.82 / 68.73 ms` | **`4.07 / 10.71 / 28.74 ms`** | **P99 降 65.2%** | **P50 降 51.5% / P99 降 26.2%** |
| **Process RSS（终值）** | `2.90 GiB` | `3.49 GiB` | **`3.06 GiB`** (`3,283,312,640 B`) | **-12.5%** | +5.4% |
| **Go Live Heap (`inuse_space`)** | — | `1.02 GiB` (`1,042.7 MB`) | **`0.98 GiB`** (`1,006.6 MB`) | -3.5% | 稳定收敛 |
| **累计堆分配字节** | `119.18 GiB` (`392 B/cmd`) | `7,410.6 GiB` (`24.3 KB/cmd`) | **`115.54 GiB` (`378 B/cmd`)** | **暴降 64.1 倍 (-98.4%)** | **低于 Echo 基线 (-3.1%)** |
| **累计堆分配对象数** | `1.373 × 10⁹` (`4.2/cmd`) | `1.660 × 10¹¹` (`507.6/cmd`) | **`1.219 × 10⁹` (`3.71/cmd`)** | **暴降 136.2 倍 (-99.3%)** | **低于 Echo 基线 (-11.2%)** |
| **CPU 总核时** | `1,708.58 s` (~2.35 核) | `19,912.06 s` (~16.51 核) | **`2,336.95 s`** (~3.86 核) | **暴降 8.52 倍 (-88.3%)** | +36.8%（更高峰值吞吐换取缩短 2m 耗时） |
| **Goroutines / Open FDs** | `318` / — | `352` / `247` | **`352`** / **`247`** | 无泄漏 | 无泄漏 |

### 6.3 修复后全程吞吐与延迟时间线（`postfix/status.jsonl`）

| 时间点 | 进度（消息数 / %） | 累计命令数 | 累计均速 (cmd/s) | P50 (ms) | P99 (ms) | Max (ms) | 过载重试 / 错误 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `30s` | `35.21M` (10.3%) | `24.56M` | `818,144` | `15.48` | `27.96` | `35.86` | `0 / 0` |
| `60s` | `56.23M` (16.4%) | `45.32M` | `754,995` | `15.22` | `34.33` | `87.20` | `0 / 0` |
| `120s` | `95.60M` (27.8%) | `85.89M` | `715,626` | `16.18` | `28.85` | `80.32` | `0 / 0` |
| `240s` | `179.57M` (52.3%) | `166.64M` | `694,266` | `15.01` | `31.31` | `130.14` | `46 / 0` |
| `360s` | `258.90M` (75.4%) | `244.26M` | `678,455` | `14.41` | `27.07` | `85.79` | `46 / 0` |
| `480s` | `325.73M` (94.9%) | `308.93M` | `643,567` | `6.92` | `13.66` | `71.44` | `46 / 0` |
| `605.2s` (EOF) | `343.40M` (100%) | `328.15M` | **`542,220`** | **`4.07`** | **`10.71`** | **`28.74`** | **`46 / 0`** |

### 6.4 修复后 706K cmd/s 满载下的 Hertz HTTP 实时探测（`postfix/hertz-http-under-load.json`）

| 接口 | 状态码 | P50 (ms) | P95 (ms) | P99 (ms) | Max (ms) |
| :--- | :---: | ---: | ---: | ---: | ---: |
| `GET /readyz` | `200` (50/50) | `0.189` | `0.596` | `16.306` | `16.306` |
| `GET /market/AAPL-USDT/snapshot?depth=20` | `200` (50/50) | `0.197` | `0.508` | `3.245` | `3.245` |
| `GET /market/NVDA-USDT/snapshot?depth=20` | `200` (50/50) | `0.211` | `0.359` | `0.431` | `0.431` |
| `GET /book/AAPL-USDT` | `200` (50/50) | `0.318` | `0.599` | `1.543` | `1.543` |
| `GET /trades/AAPL-USDT` | `200` (50/50) | `0.208` | `0.634` | `1.265` | `1.265` |

### 6.5 修复后剩余热点分布（健康均衡，无单点异常）

- **中段 30s CPU（`5.05 核` 均耗，总采样 `151.55s`）**：
  - UDS 批量接入 `Exchange.AppendBatchInto`：`16.83%`
  - 撮合分片应用 `sequencer.(*marketApplyWorker).run`：`16.15%`
  - WAL 落盘 `wal.(*Log).commitWriteGroup`（`syscall.Fdatasync` `12.44%`）：`14.75%`
  - 行情投影 `runMarketDataConsumer`（纯 Treap+Map 状态更新）：`14.27%`
  - Sequencer 调度 `runApplyCoordinator`：`11.77%`
- **终态堆分配（总 `113.51 GB`）**：主要来自 Kafka 批写 `kafka-go.(*writeBatch).add`（`20.05%` / `22.76 GB`）、订单簿 `priceNodePool`（`3.76%`）、`ReservationID`（`3.55%`）与 `command.decode`（`3.42%`），无任何热路径异常放大。
- **终态活跃内存（`inuse_space = 1,006.6 MB`）**：主要为 `orderArena`（`343.8 MB`）、MPSC/SPSC Ring（`132.2 MB`）、`Kafka Dispatcher`（`78.8 MB`）和 `marketState`（`64.3 MB`）；RSS `3.06 GiB` 与 `go_memory_gc_goal_bytes = 2.89 GiB` 吻合，`GOGC=200` 下 GC 稳定无抖动。

---

## 7. 归档产物索引

- **修复前归档（`d78230c`）**：
  - [summary.json](./summary.json)、[result.json](./result.json)、[status.jsonl](./status.jsonl)、[hertz-http-under-load.json](./hertz-http-under-load.json)
  - [exchange-mid.prom](./exchange-mid.prom)、[exchange-final.prom](./exchange-final.prom)、[replay-mid.prom](./replay-mid.prom)、[ps-mid.txt](./ps-mid.txt)
  - [exchange-cpu-mid-30s.pprof](./profiles/exchange-cpu-mid-30s.pprof)（[cum top](./profiles/exchange-cpu-top-cum.txt)、[flat top](./profiles/exchange-cpu-top-flat.txt)）
  - [exchange-heap-final.pprof](./profiles/exchange-heap-final.pprof)（[inuse top](./profiles/exchange-heap-inuse-top.txt)、[alloc_space top](./profiles/exchange-heap-alloc-space-top.txt)、[alloc_objects top](./profiles/exchange-heap-alloc-objects-top.txt)）
  - 原始运行目录：`/data/crypto-exchange-data/nasdaq-multisymbol-soak/runs/hertz-phase4-full-20261218T045804Z`
- **修复后归档（P0+P1 复测）**：
  - [postfix/summary.json](./postfix/summary.json)、[postfix/result.json](./postfix/result.json)、[postfix/status.jsonl](./postfix/status.jsonl)、[postfix/hertz-http-under-load.json](./postfix/hertz-http-under-load.json)
  - [postfix/exchange-mid.prom](./postfix/exchange-mid.prom)、[postfix/exchange-final.prom](./postfix/exchange-final.prom)、[postfix/replay-mid.prom](./postfix/replay-mid.prom)、[postfix/ps-mid.txt](./postfix/ps-mid.txt)
  - [postfix/profiles/exchange-cpu-mid-30s.pprof](./postfix/profiles/exchange-cpu-mid-30s.pprof)（[cum top](./postfix/profiles/exchange-cpu-top-cum.txt)、[flat top](./postfix/profiles/exchange-cpu-top-flat.txt)）
  - [postfix/profiles/exchange-heap-final.pprof](./postfix/profiles/exchange-heap-final.pprof)（[inuse top](./postfix/profiles/exchange-heap-inuse-top.txt)、[alloc_space top](./postfix/profiles/exchange-heap-alloc-space-top.txt)、[alloc_objects top](./postfix/profiles/exchange-heap-alloc-objects-top.txt)）
  - 原始运行目录：`/data/crypto-exchange-data/nasdaq-multisymbol-soak/runs/hertz-phase4-postfix-20261218T054555Z`
