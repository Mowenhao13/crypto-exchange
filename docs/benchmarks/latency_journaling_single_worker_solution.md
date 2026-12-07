# Latency Journaling 单 Worker 延迟与容量优化方案

日期：2026-12-07

代码基线：`c9c16063d65a3766866b591067fc9012179ac200`

问题分析文档：[latency_journaling_single_worker.md](./latency_journaling_single_worker.md)

## 1. 核心判断与设计原则

### 1.1 物理吞吐与延迟预算

在 `200K/s` offered rate 与 `messages_in_group_limit = 256` 的配置下：

```text
200,000 / 256 = 781.25 batches/s
每批端到端时间预算 = 1.28ms
```

单次物理 `fdatasync` 的耗时通常就在 `1.0–1.5ms` 量级。只要执行路径保持“每次 `fdatasync` 最多覆盖 256 条命令且与下一批完全串行阻塞”，单 worker 的理论持久化上限就无法稳定跨过 `200K/s`。

解决方向不是削弱持久化保证，而是引入 **异步 WAL 流水线（`depth = 2~4`）+ WAL 写线程自然合批（Group Commit Coalescing）**：

- 当 Batch N 正在执行磁盘 `write + fdatasync` 时，worker 并行完成 Batch N+1、N+2 的准备、编码与入队；
- WAL 写协程醒来后通过 `nextWriteGroup` 将多个等待中的 Batch 合并进同一次 `fdatasync`，单次刷盘覆盖 `512–1024+` 条命令；
- 消除“队列持续满载 -> producer 256 次 spin + `Gosched()` 死循环 -> 调度器风暴”的正反馈放大效应，把 p50 从秒级（过载排队）拉回物理持久化延迟下界（数毫秒级）。

### 1.2 线性一致性与持久化边界

严格遵循项目既定的单写者原则、有界队列与线性一致性要求：

- **Durability-before-Apply**：命令按入队序号确定全局全序 -> 按严格顺序写入 WAL 并完成对应批次的 `fdatasync` -> 仅在 `AppendFuture` 落盘确认后按 FIFO 顺序 `applyPrepared` 到 Orderbook 并触发 completion；
- **线性化点（Linearizability Point）**：WAL 顺序落盘并完成对应批次 `fdatasync`（与 `apply` 严格保序绑定，不向外部提前暴露未持久化状态）；
- **有界性与背压**：`taskRing`、`inFlight` 槽位及 WAL 写队列均保持严格有界，队列满时采用阻塞/事件通知背压，禁止无界增长。

---

## 2. 分阶段实施方案

### Phase 0：补齐观测指标与容量曲线基线（先量再改）

在改动撮合或 WAL 路径之前，先补齐测量工具，避免单点 `200K/s` 误判。

1. **多档 Rate Sweep 与独立 Warmup / Profile 控制**
   - 涉及文件：
     - `benchmark/cmd/perfbench/main.go`
     - `benchmark/exchangecore/config.go`
     - `benchmark/exchangecore/runner.go`
   - 改造要点：
     - 新增 CLI 参数与 `RunOptions` 字段，支持 `--latency-rates`（例如 `25000,50000,75000,100000,125000,150000,175000,200000`）或保留 `--latency-start-rate / --latency-rate-step / --max-latency-rates` 并增加 `--latency-stop-on-p50-ms`（默认 `10ms`，设为 `0` 时完整跑完拐点曲线）；
     - 支持 `--latency-warmup-rate`（默认改为贴近目标 rate，而非硬编码 `1M/s`）与 `--latency-warmup-commands`（如 `200K–500K`），避免 warmup 本身制造 5 倍过载与磁盘抖动；
     - 新增 `--journal-write-mode`（`inline` / `async`）、`--journal-pipeline-depth`（`1` / `2` / `4`）、`--ring-mode`（`mpsc` / `spsc`，仅用于单生产者单消费者对照实验）；
     - 新增 `--profile-measured-only`，在 `runScheduledCycle` 中仅对非 warmup 的 measured cycle 启停 `pprof.StartCPUProfile`，彻底剥离 warmup 污染。

2. **全链路分阶段耗时与队列打点**
   - 涉及文件：
     - `source/backend-final/internal/persistence/wal/async.go`
     - `benchmark/exchangecore/report.go`
     - `benchmark/exchangecore/executor.go`
   - 改造要点：
     - 在 `wal.Log` 中增加轻量级统计（仅在 WAL 单写协程内累加或使用无争用原子计数，零热路径竞争）：`WriteDuration`、`SyncDuration`（`fdatasync` 分位数）、`CommitBatches`、`CommitRecords`、`CommitBytes`、`CoalescedRequests`（单次 `commitWriteGroup` 合并的上游批次数量）；
     - 在 `LatencyRate` 报告结构中新增 `JournalMetrics` 与 `QueueMetrics`：`batch_size`（min / p50 / p99 / max）、`group_wait_ns`、`encode_ns`、`wal_write_ns`、`wal_fsync_ns`、`apply_ns`、`queue_depth`（p50 / p99 / max）以及 `producer_backpressure_ns`（阻塞等待总时长与次数）。

3. **建立 Inline 基线曲线**
   - 不改引擎逻辑，先执行 `inline` 模式 8 档 rate sweep，记录不同速率下的 p50 / p99 / p99.9 / worst 与 fsync 延迟，确定当前同步路径在目标 SLO 下的实际拐点（saturation knee）。

---

### Phase 1：异步 Durable 流水线、双阈值组提交与有界背压（核心修复）

目标：解除 `inline` 串行瓶颈，消除 `enqueueTask` 915 万次自愿上下文切换风暴。

1. **重构 `engineWorker` 的 Journaling 流水线状态机**
   - 涉及文件：`benchmark/exchangecore/executor.go`
   - 改造要点：
     - `journalWriteModeForFamily(FamilyLatencyJournaling)` 默认切为 `wal.WriteModeAsync`，同时保留 `--journal-write-mode=inline` 作为对照基线；
     - 在 `engineWorker` 内引入容量为 `pipelineDepth`（默认 `2` 或 `4`）的有界环形在途槽 `inFlight`：
       ```text
       [Producer] --taskRing(MPSC/SPSC)--> [Matching Worker]
                                              │
           1. Drain 阶段：按 (数量 >= groupLimit || 等待 >= maxGroupDuration) 封批
           2. Submit 阶段：prepareBatch -> journal.AppendBatch (非阻塞入 wal.requests) -> 压入 inFlight
                                              │                                     │
                                              │   <-- 并行重叠：WAL Writer 后台 write + fdatasync -->
                                              │       (多批自动在 nextWriteGroup 合并为单次 fdatasync)
           3. Complete 阶段：检查 inFlight[head].future.Done()（非阻塞优先；inFlight 满或无新任务时阻塞等）
                             -> 严格按 FIFO 顺序 applyPrepared -> RecordNanos -> notifyTaskCompletion
       ```
     - 每次主循环优先使用非阻塞 `select { case <-inFlight[head].future.Done(): ... default: }` 回收全部已落盘的在途批次并立刻 `apply + notify`，防止已落盘命令因等待下一批而白白拉长尾延迟；
     - 仅当 `len(inFlight) < pipelineDepth` 时才继续拉取并提交下一批；当 `len(inFlight) == pipelineDepth` 时阻塞等待 `inFlight[head].future.Done()`，形成天然背压；
     - 收到关闭信号或进入批模式切换前，必须 drain 完所有 `inFlight` 批次，确保确定性与零丢单。

2. **实现真正的“数量 + 时间”双阈值 Group Commit**
   - 涉及文件：`benchmark/exchangecore/executor.go`
   - 改造要点：
     - 将 `Scenario.Performance.MaxGroupDuration`（如 `10us`）透传至 `EngineOptions` 与 `engineWorker`；
     - 为避免高频创建 `time.NewTimer(10us)` 带来额外堆分配和定时器轮开销，在攒批循环中记录首条任务出队时间戳 `batchStartNS := time.Now().UnixNano()`，循环 `TryDequeue` 直到满足任一提交条件：
       1. `len(tasks) >= w.groupCommitSize`；
       2. `time.Now().UnixNano() - batchStartNS >= w.maxGroupDurationNS`；
       3. 队列暂空且存在已就绪的 `inFlight[head]`（立即提交并进入回收阶段，不空等）；
       4. `w.closed.Load()`；
     - 低负载（如 `25K/s`，平均每 40us 到来一条）时最多等待 `maxGroupDuration` 即发盘；高负载（`200K/s`）时由 `groupCommitSize` 和 WAL writer 的 `nextWriteGroup` 合批吸收 `fdatasync` 成本。

3. **重构两类 Spin 等待策略（不采用 `Mutex/Cond`，统一收敛为“无锁快路径 + 原子等待标志 + cap=1 控制通道”）**
   - 涉及文件：`benchmark/exchangecore/executor.go`、`source/backend-final/internal/ringbuffer/mpsc/ring.go`
   - **为什么不采用 `sync.Mutex` / `sync.Cond` 替换**：
     - 这两处 spin 本质上是无锁环形队列在**空/满慢路径上的等待策略（Wait Strategy）**，而非保护临界区的 spinlock；若用 `Mutex` 替代 MPSC，会使高频数据面每次入队/出队都持锁，违背 `AGENTS.md` 优先使用 `internal/ringbuffer` 的要求；
     - `sync.Cond.Wait()` 无法与 `<-ctx.Done()` 和 `<-worker.done` 原生组合进 `select`；同时严格避免丢唤醒（lost wakeup）需要快路径加锁或复杂双检，满载反压下会放大多生产者锁竞争。
   - **第 2 类（最紧迫）：Producer 满队列 `enqueueTask` 自旋替换**
     - 当前队列满时 `256` 次自旋后进入无退避 `runtime.Gosched()` 死循环，是 `latency-journaling` 出现 915 万次上下文切换与 `71.8%` `goschedImpl` 的直接诱因。
     - **推荐方案 A（阻塞背压，适用于 offered-rate benchmark）**：参照 `wal/async.go` 的 `spaceAvailable` 机制，为 `engineWorker` 增加 `spaceAvailable chan struct{}`（容量 1）和 `producerWaiting atomic.Bool`：
       1. **快路径**：直接 `TryEnqueue` 成功返回，完全无锁；
       2. **慢路径**：短暂自旋（共享核 `0–32` 次，隔离核可略高）后置位 `producerWaiting.Store(true)`，再执行一次 `TryEnqueue` 防止检查与挂起之间丢唤醒，随后通过 `select` 阻塞等待 `<-worker.spaceAvailable` / `<-ctx.Done()` / `<-worker.done`；
       3. **批量/水位唤醒**：`engineWorker` 批量出队（如 drain 完一个 `groupCommitSize` 批次或释放出一定水位空间）后，仅在 `w.producerWaiting.Load()` 为真时执行一次非阻塞 `spaceAvailable <- struct{}{}`，防止“腾出 1 槽即唤醒、塞入 1 条又睡”的乒乓效应。
     - **生产接入层备选方案 B（显式拒绝 / Load Shedding）**：真实 Gateway 场景在持久层持续过载时，队列满也可直接返回 `ErrQueueFull` 做限流拒绝，避免拖死上游连接。
   - **第 1 类：Worker 空队列 `engineWorker.run` 自旋优化**
     - 将非阻塞 `select { case batch := <-w.batchCh: default: }` 移出高频热循环，改为由 `batchPending atomic.Bool` 触发检查；
     - 按核拓扑采用分级 `WaitStrategy`：在非隔离核或 `workers >= GOMAXPROCS` 时将 `idleSpins` 降至 `0–32`，空队列直接进入 `w.taskRing.Wait(nil)` 让出 P；仅在隔离绑核且不超卖时启用较长纯 `TryDequeue` 自旋（`256–1024` 次）换取亚微秒唤醒延迟。
   - **等待策略方案对照**：
     | 方案 | 快路径开销 | 支持 `ctx`/关闭 | 满载 CPU/调度 | 适用性 |
     |---|---|---|---|---|
     | 当前 `256 spin + Gosched` | 极低 | 是 | 极差（915 万次切换） | 仅适合永不满载的隔离核 |
     | `sync.Mutex + sync.Cond` | 高（快路径需锁或复杂双检） | 否（不支持 `select`） | 中 | 不推荐 |
     | **无锁 Ring + `atomic` 标志 + `chan struct{}`(cap=1)** | **极低（快路径无锁）** | **是（原生 `select`）** | **极好（真正 park + 批量唤醒）** | **推荐（两类 spin 统一收敛）** |

4. **收敛 `encodeCommandBatch` 并发分片策略**
   - 涉及文件：
     - `benchmark/exchangecore/executor.go`
     - `source/backend-final/internal/persistence/command/command.go`
   - 改造要点：
     - `defaultJournalEncodeShards(1)` 当前返回 `4`，导致单 worker 每批 256 条都会临时派生 4 个 goroutine 并通过 `WaitGroup` 同步，调度成本高于编码本身；
     - 提高 `minCommandsPerEncodeShard`（例如单分片至少 `1024` 条），低于阈值直接走单协程 `shards = 1`，仅在超大批量（如 throughput / prefill 4096 条）开启并发编码。

---

### Phase 2：消除热路径堆分配与 WAL 拷贝/时间戳开销（压缩尾延迟与 GC）

按 `latency-journaling-margin`（1.028 GiB）与 `journaling-medium`（4.16 GiB）分配热点逐项清零。

1. **复用 `inFlight` 槽位内的批缓冲**（消除 `prepareBatch` 544.6 MiB 分配）
   - 在 `benchmark/exchangecore/executor.go` 中为每个 `inFlight` 槽预分配并复用 `tasks []taskRequest` 与 `primitives []persistencecommand.Command`（`prepareBatchInto(dst, tasks)`），槽位回收后截取 `[:0]` 并清零引用字段避免 GC 滞留，实现稳态零分配。

2. **消除 `wal.appendRecord` 与 `command.appendEncode` 的临时切片分配**（消除 583 MiB 分配）
   - 在 `source/backend-final/internal/persistence/wal/record.go` 和 `source/backend-final/internal/persistence/command/command.go` 中，将 `dst = append(dst, make([]byte, n)...)` 替换为 `slices.Grow(dst, n)` 后扩展切片长度（`appendEncode` 对 `payload[36]` 显式写入 `0` 或 `1`，防止复用脏字节）。

3. **优化 `wal.commitWriteGroup` 与编码输出缓冲池**（消除 48.7 MiB + 158.4 MiB 分配及 16.5% CPU）
   - 涉及文件：
     - `source/backend-final/internal/persistence/wal/async.go`
     - `source/backend-final/internal/persistence/command/command.go`
   - 改造要点：
     - `commitWriteGroup` 每批仅调用 **1 次** `nowNS := l.opt.Now().UnixNano()`，不再对每条记录重复调用 `time.Now()`；
     - `wal.Batch` 支持 `SkipIndexes bool`（或由 `AppendFuture` 返回紧凑的 `(firstIndex, count)`，因为同一批 WAL 索引严格连续），避免每批分配最终被忽略的 `indexes` 切片；
     - `encodeCommandBatch` 通过 `sync.Pool` 复用 `payloads [][]byte` 切片头（在 `Release` 回调中清零元素并归还）。

4. **修复 `prefill` 不分片导致的巨型缓冲滞留**（避免 huge 场景 516ms GC 停顿与 22 GiB RSS）
   - 在 `benchmark/exchangecore/runner.go` 中，当 `scenario.Plan.Journaling` 为 true 时，`workload.Fill` 改走分片执行（如按 `groupSize=4096` 批提交），不再把 30M 条一次性塞入单个 `executeBatch`，防止 `w.assignedBuf` 与 `l.writeBuf` 膨胀到数 GB 并永久滞留。

5. **增加单生产者 SPSC 对照路径**（对齐 `AGENTS.md` 队列所有权原则）
   - 基于仓库已有的 `source/backend-final/internal/ringbuffer/spsc`，仅在 benchmark 单生产者单消费者模式下通过轻量 `Wait/Notify` 封装提供 `--ring-mode=spsc` 对照实验，量化 MPSC CAS 与伪共享成本占比；多生产者场景继续严格使用 MPSC。

---

### Phase 3：隔离核压测、验证门禁与回归对比

1. **分支与工作树规范**
   - 遵循 `AGENTS.md`，从 `main` 切出短期功能分支 `feat/latency-journaling-pipeline`，独立工作树建在 `~/projects/crypto-exchange-worktrees/feat-latency-journaling-pipeline`。

2. **隔离核与调度稳定性**
   - 压测脚本支持 `taskset` 绑定独立物理核（如 3 个核分别承载 producer、matching worker、WAL writer，避免与 `GOMAXPROCS` 争抢）；
   - 在隔离核模式下验证 `runtime.LockOSThread()` 与短自旋退避的收益；非隔离宿主机保持默认低争用阻塞背压，防止 busy-spin 影响同宿主服务。

3. **正确性与并发门禁**
   - 双模块全量竞态检查：
     ```bash
     cd source/backend-final && go test -race -count=1 ./...
     cd benchmark && go test -race -count=1 ./...
     ```
   - 补充/执行 WAL + Engine 流水线乱序防护、崩溃恢复重放测试及 Porcupine 线性一致性检查，确保 `async depth=2/4` 下所有场景 `command_errors=0`、`crossed_books=0`，且最终 state hash 与 `inline` 及 2026-12-03 基线完全一致。

4. **对比实验矩阵与必出产物**
   - 固定 `seed=23`、single worker、`group=256`、8 档 rate sweep（`25K → 200K/s`），对比 4 组配置：
     1. `inline`（基线）
     2. `async depth=2`（MPSC）
     3. `async depth=4`（MPSC）
     4. `async depth=2/4`（SPSC 单生产者对照）
   - 产物统一归档至 `docs/testing/2026-12-XX-latency-journaling-single-worker/`，必须包含：
     1. 多档 offered rate 与 achieved rate；
     2. p50 / p90 / p99 / p99.9 / p99.99 / worst 延迟；
     3. `batch_size`、`group_wait`、`encode`、`wal_write`、`wal_fsync`、`apply` 分位数、`queue_depth` 及 `producer_backpressure`；
     4. WAL bytes、batch 数量、GC 次数、pause total、heap in-use、进程 RSS/HWM；
     5. 仅覆盖 measured cycle 的标准 CPU / Heap pprof；
     6. state hash 与 command error 校验；
     7. 各模式在目标 p99 SLO（如 `p99 <= 10ms` / `20ms`）下的**最大可持续速率（Max Sustainable Rate）**。

---

## 3. 预期效果与物理风险边界

- **预期收益**：
  - `latency_journaling_margin` 与 `latency_journaling_exchange` 在 `200K/s` 下脱离持续积压状态，achieved rate 接近 `200K/s`，p50 从 `2.8–3.2s` 下降至数毫秒级（约 1–2 倍物理 `fdatasync` 耗时）；
  - 自愿上下文切换（此前 `915 万` 次）下降 1–2 个数量级，稳态热路径堆分配趋近于零。
- **物理风险边界**：
  - 端到端延迟下界受限于宿主机存储设备的真实 `fdatasync` 延迟与共享宿主（QEMU + MySQL / Kafka / ClickHouse）I/O 抖动；若磁盘偶发 `10–70ms` fsync 尖刺（此前 `persistence_exchange` 曾出现单次 `74.95ms`），`p99.9 / worst` 仍会反映底层 I/O 抖动。借助 Phase 0 新增的 `wal_fsync_ns` 分位数，可将“代码/调度瓶颈”与“磁盘硬件抖动”明确解耦。

---

## 4. Phase 4 / 后续迭代：消除 `fdatasync` 尖刺与 p99 积压放大改造方案

### 4.1 基线复测数据与数学下界分析（基于 `main` `1f166ff`）

合入有界异步 WAL 流水线（`1f166ff`）后，在 `main` 基线下复测 `latency_journaling_margin`（`200K/s` offered rate，3,000,000 条命令）：

| 指标 | inline 模式 | async depth 4 |
|---|---:|---:|
| 实际速率 | 152,993/s | 194,878–199,979/s |
| p50 | 1,988ms | 2.2–2.6ms |
| p99 | 4,586ms | 7.6ms 到约 1.2s，波动很大 |

最新带 WAL Telemetry 的一次全量测试观测值：

| 指标 | 实测值 |
|---|---:|
| 实际速率 | 194,878/s |
| p50 | 2.428ms |
| p99 | 697.565ms |
| 平均 `fdatasync` | 1.093ms |
| 最大 `fdatasync` | 777.312ms |
| `>1ms` 的 `fdatasync` | 1,571 次 |
| `>10ms` 的 `fdatasync` | 12 次 |
| WAL 队列峰值 | 3 |
| producer 等待 | 0 |

**核心数学下界分析**：

- 3,000,000 条命令在 `200K/s` 下理论测试窗口为 `15s`，其中 `p99` 之外的尾部仅占 `1% = 30,000` 条命令（对应 `150ms` 的到达流量）；
- 当 WAL 写协程遇到一次 **`777.312ms`** 的单次 `fdatasync` 阻塞时，该阻塞窗口内持续到达 `200,000 * 0.7773 ≈ 155,462` 条命令（占全部 3M 样本的 **5.18%**）；
- 即使阻塞结束后的恢复速率无穷大（0ms 瞬间清空积压），第 99 百分位命令的**理论绝对等待下界**依然高达 `777.3ms - 150ms = 627.3ms`，加上后续积压消化时间，恰好对应实测的 **`697.565ms`**；
- 因此，只要关键路径上仍存在单盘数百毫秒的 `fdatasync` 尖刺，仅调整上层 `depth` 或优化内存撮合代码在数学上无法将 `p99` 压低至百毫秒以内；必须从 **存储与 WAL 写入层、代码积压消化层、生产分布式架构层** 三层协同改造。

---

### 4.2 第一层：文件系统与 WAL 存储层改造（根治 `fdatasync` 百毫秒尖刺）

检查宿主机与当前 WAL 实现发现三个直接诱发 ext4 `fdatasync` 阻塞的因素：
1. `/tmp` 与项目目录共享根分区 `/dev/sda2`（ext4 `rw,relatime`、单块 QEMU 磁盘），与 MySQL、Kafka、ClickHouse、Docker/K8s 共用文件系统及默认脏页阈值（`vm.dirty_background_ratio=10`、`vm.dirty_ratio=20`）；当前 `wal.go` 使用 `O_APPEND` 追加写入，每次扩容 `i_size` 与新分配 extent 都会迫使 `fdatasync` 提交 **ext4 JBD2 全局日志事务**，将同分区其他服务的脏数据与元数据刷盘拖入当前 WAL 关键路径；
2. 当前 `MaxSegmentBytes = 256 MiB`，3M 条命令写入约 `267 MiB`，压测中途恰好触发同步 `rotate()`（执行 `syncCurrent` + `OpenFile(O_CREATE)` + `syncDirectory(l.dir)`）；
3. 每条记录独立封装 32B WAL header 与字符串 market 名称，单条约 89B，放大了物理写入量。

#### 改造要点

1. **WAL 预分配、预清零与固定偏移原地覆盖写入（`wal/wal.go`、`wal/async.go`）**
   - 后台预备协程提前创建下一段 Segment，执行 `fallocate` 并**主动预写零**（避免仅 `fallocate` 产生 unwritten extents 在首次写入时仍触发 ext4 元数据日志提交），并提前完成新文件 `fsync` 与目录 `syncDirectory(dir)`；
   - 运行期写盘弃用 `O_APPEND`，改为在固定 `MaxSegmentBytes` 文件上按已知偏移执行 **`pwrite`（保持 `i_size` 与 extent 树恒定）**，结合记录长度/CRC/magic 哨兵识别有效尾部；Segment 归档/截断后直接回收复用（Segment Recycling），彻底消除关键路径上的 `rotate()` 与 `syncDirectory()` 阻塞，最大化避开 JBD2 全局事务等待。

2. **WAL Batch Frame 紧凑编码**
   - 将同一次 `commitWriteGroup` 内的多条命令聚合为 **单个 Batch Frame**（共享 1 个 32B frame header + 1 次硬件 SSE4.2 `crc32.Castagnoli` 校验），并用紧凑 `uint32` symbol ID 替代每条记录重复写入 market 字符串；
   - 预计可将 WAL 写盘字节数压缩 **40%–50%**（`267 MiB → ~140 MiB`），直接降低写带宽消耗并避免 256 MiB 分段在中途轮转。

3. **存储隔离与内核脏页限流（环境与生产部署）**
   - 生产与独立压测环境下 WAL 目录独占专用 NVMe 设备或独立分区（挂载 `noatime`），避免与 MySQL / Kafka / ClickHouse 共享块设备与 JBD2 事务；
   - 收紧 Linux 内核脏页上限（设置 `vm.dirty_background_bytes` / `vm.dirty_bytes` 如 `64MB / 256MB` 替代百分比 `10% / 20%`），防止后台累积数 GB 脏页引发突发性长尾回写；
   - 对单机极致稳态场景，可进一步引入 **`O_DIRECT`（4KB 对齐写入）+ `O_DSYNC`**（或 `io_uring` + `RWF_DSYNC`）完全绕过内核 Page Cache 抖动。

---

### 4.3 第二层：代码层消除积压放大器（应对 10–50ms 级中小型抖动）

对于存储介质仍可能出现的 `5–50ms` 常规抖动，当前 `main`（`1f166ff`）在恢复期存在放大机制，需要按以下两点重构：

1. **自适应积压合批（Adaptive Backlog Batching，修改 `benchmark/exchangecore/executor.go`）**
   - **现状问题**：遇到 `20ms` 抖动时队列可瞬间堆积 `~4,000` 条命令，但当前仍固定受限于 `groupCommitSize = 256`、`journalPipelineDepth = 4`（总在途上限仅 `1,024` 条），恢复吞吐 `μ_drain` 只略高于 `200K/s`，导致一个 `20ms` 尖刺需要上百毫秒才能排空；
   - **改造方案**：将批大小拆分为 **稳态上限（`baseGroupSize = 256`，保障稳态 2ms 级 p50）** 与 **积压冲刺上限（`burstGroupSize = 2048–4096`）**。在 `collectTaskBatch` 中检查 `w.taskRing.Len()`：当 `taskRing.Len() > baseGroupSize`（表明下游刚经历 fsync 抖动且上游已积累队列）时，自动放宽本次拉取上限至 `burstGroupSize`，使恢复期单次 `fdatasync` 直接消化 2,048–4,096 条积压，将 `μ_drain` 抬升至 **`1.5M–2M+/s`**，在 1–2 个 sync 周期内快速排空积压。

2. **清除剩余热路径定时与时间戳摩擦**
   - **消除 `10us` 级别 `time.NewTimer` 调度开销**（`executor.go`）：`max_group_duration = 10us` 远小于 Go 定时器系统唤醒粒度；当 `len(w.inFlight) > 0`（已有批次在途刷盘）时，`collectTaskBatch` 直接非阻塞收拢当前已到达任务立即提交或回收，仅在系统完全空闲时阻塞 `Wait`；
   - **消除 `commitWriteGroup` 逐条时钟与软件 CRC**（`wal/async.go`、`wal/record.go`）：将 `l.opt.Now().UnixNano()` 从逐条循环提至每批执行 **1 次**；新格式版本启用硬件加速的 **`crc32.Castagnoli`**（利用本机已具备的 `sse4_2` 指令集，替代在无 `pclmulqdq` QEMU 环境下只能走软件 slicing-by-8 的 `crc32.IEEETable`）。

#### 4.3.1 本次实施范围（2026-12-08）

本次先落地风险最低、可独立回滚的积压合批路径：

1. **稳态/积压双批大小**
   - 稳态继续使用 `messages_in_group_limit = 256`，保持低负载 p50。
   - 新增 `journal_burst_group_size = 4096`。
   - 当 worker 已取出一条任务后，如果 `taskRing` 仍至少有 256 条积压，则本批自动放宽到 4096 条。
   - 积压批次不再等待 `max_group_duration`，直接消费当前可用队列，避免 10us timer 与积压恢复过程互相放大。

2. **在途批次期间关闭定时攒批**
   - 当 `len(inFlight) > 0` 时，worker 已有命令在等待 WAL 落盘；新批次直接使用当前可用任务，不再启动 10us timer。
   - 仅当没有在途批次、队列为空且当前仍是稳态 256 条批次时等待 `max_group_duration`。

3. **固定缓冲容量与时间戳去重**
   - `inFlight` 槽位的 task、primitive、result 缓冲按 `journal_burst_group_size` 预分配并复用，避免积压恢复时重新扩容。
   - `commitWriteGroup` 每次物理提交只调用一次 `Now()`，同组记录共享 batch timestamp，移除逐条记录时钟调用。

4. **可观测与对照参数**
   - 新增 CLI：`--journal-burst-group-size`。
   - 保留 `--journal-pipeline-depth`、`--journal-max-group-duration` 和 `--journal-write-mode`，支持基线/优化对照。
   - 全量结果必须记录 p50、p90、p95、p99、p99.9、p99.99、worst、实际 WAL batches、`fdatasync` 最大耗时、慢同步次数、GC 和 RSS。

验收要求：

- `latency_journaling_margin` 最终 state hash、command errors 和 crossed books 与基线一致；
- `go test -race -count=1 ./...` 在两个 Go module 中通过；
- 新增大批次最小 4096 条命令，且完整覆盖命令有效；
- 若 p99 无改善，必须结合 `fdatasync` 长尾数据说明是存储边界，而不是继续增加 pipeline depth。

#### 4.3.2 全量对照结果（2026-12-08）

使用同一二进制、同一 `latency_journaling_margin`、`200K/s`、3,000,000 commands 和
`depth=4`，仅切换 `journal_burst_group_size`，各运行三轮：

| 指标（中位数） | burst=256（关闭） | burst=4096（启用） | 变化 |
|---|---:|---:|---:|
| 实际速率 | 199,964/s | 199,974/s | +0.005% |
| p50 | 40.616ms | 2.274ms | -94.4% |
| p99 | 817.103ms | 333.578ms | -59.2% |
| p99.99 | 903.610ms | 448.397ms | -50.4% |
| 最大 RSS | 337,128KiB | 346,480KiB | +2.8% |
| 最大 `fdatasync` | 657.242ms | 440.269ms | -33.0% |
| `>10ms fdatasync` | 21 | 9 | -57.1% |

启用后的三轮 p99 分别为 `519.176ms`、`271.188ms`、`333.578ms`，p50 分别为
`2.315ms`、`2.274ms`、`2.223ms`。三轮均满足：

```text
state hash = 12588671672365965203
command_errors = 0
crossed_books = 0
```

结论：

- 自适应积压合批显著消除了尖刺后的恢复放大，p50 不再被偶发 WAL 阻塞拖到几十毫秒；
- 单次数百毫秒的 `fdatasync` 仍然存在，因此 p99 仍未达到 10ms 级 SLO；
- 下一阶段若继续压 p99，必须处理存储层 `fdatasync` 长尾或采用多数派复制，不应继续增加 pipeline depth。

#### 4.3.3 按场景选择调度策略（2026-12-08）

后续 multi-symbol latency 优化中的 producer yield 与 worker handoff spin 不能无条件应用到
单 worker journaling 场景。现改为由 `PerformanceConfig` 驱动：

| 场景类型 | Producer pacing yield | Worker idle spin |
|---|---|---|
| 单 worker latency / command latency / hiccup | 关闭 | `1024` |
| 单 worker latency-journaling | 关闭 | `1024` |
| multi-symbol latency（workers > 1） | 每 8 条命令一次 | 自动策略 |
| 任何场景且 `GOMAXPROCS=1` | 按配置 | 强制 `8` |

自动策略保持 multi-symbol 优化原有行为：

- `workers < GOMAXPROCS`：完全事件驱动；
- `workers >= GOMAXPROCS`：1024 次 handoff spin 后进入事件等待。

代码保留 atomic completion、per-worker histogram 和 `batchPending`，仅将调度相关策略
按场景拆分。`latency_journaling_margin` 三轮全量运行的自愿上下文切换降至
`74,991–89,539`，此前统一应用 periodic yield 时为 `360,711–468,402`。

本轮 p99 仍受当时宿主 `fdatasync` 均值上升影响，三次最大同步分别为
`822.551ms`、`523.029ms`、`774.691ms`，因此不能把 p99 变化归因于调度策略。调度策略
的验收指标是上下文切换、p50 和 CPU 行为，而不是替代存储层优化。

---

### 4.4 第三层：分布式生产架构演进（彻底移出单盘 `fdatasync` 关键路径）

对齐项目向多品种、高并发**分布式撮合系统**演进的目标（参见 `AGENTS.md`）：

1. **Quorum 内存复制 + 异步落盘（Replicated Sequencer，核心生产解法）**
   - 参考主流高并发交易所（Raft / Aeron Cluster）模式，将延迟关键路径上的同步持久化点从 **“单机本地盘 `fdatasync`（均值 ~1ms，长尾 10–777ms）”** 迁移为 **“同机房多数派副本内存复制确认（网络 RTT ~0.1–0.3ms，无本地磁盘 JBD2 与 SSD GC 尖刺）”**；
   - 各副本本地后台异步批量刷盘并定期生成 V3 Streaming Snapshot + 截断旧 WAL；保证多数派不丢数据的同时，彻底把物理磁盘尾延迟从撮合路径解耦；
   - 同步明确线性化点并纳入 Porcupine 线性一致性与崩溃/脑裂恢复验证。

2. **多品种水平分片与专用硬件配合**
   - 保持按交易对/分片独立 WAL（multi-symbol 模式下单 worker 均摊速率显著低于单品种极限，抗抖动安全边际成倍扩大）；
   - 若单机单品种场景仍强制要求同步本地落盘同时达成 `200K/s + p99 < 10ms`，必须在硬件侧使用带掉电保护（PLP）的独占企业级 NVMe / 持久化内存设备，配合 `4.2` 与 `4.3` 的存储/代码改造。

---

### 4.5 诊断定位与分步实施验证清单

1. **1 分钟定性对照实验（分离代码开销与宿主磁盘抖动）**
   - 将 WAL 临时目录挂载至 `/dev/shm`（tmpfs，消除物理磁盘 `fdatasync` 阻塞）重跑 `latency_journaling_margin`，测量纯内存+管道+编码+调度路径的 `p99` 上限；
   - 在默认 `/tmp`（ext4）运行的同时执行 `iostat -xz 1` 监控 `/dev/sda` 的 `w_await` 与 `%util`，并核对 `>10ms fdatasync` 发生时刻与 `wal.rotate` / 宿主机后台服务的关联性。

2. **分步落地优先级**
   - **Step 1**：先落地 `4.3` 的 **自适应积压合批（稳态 256 / 积压 2048–4096）+ 每批单次 `time.Now()` + 非阻塞 `inFlight` 收集**（改动小，直接压缩中小型抖动放大）；
   - **Step 2**：在独立特性分支落地 `4.2` 的 **WAL 预分配预清零固定偏移 `pwrite` + 后台段准备 + Batch Frame 紧凑编码（SSE4.2 Castagnoli）**，并在独立分区/限流脏页环境下验证 `>10ms fdatasync` 次数与 `max fdatasync` 降幅；
   - **Step 3**：在分布式 Sequencer 阶段引入 `4.4` 的 **Quorum 复制日志 + 异步刷盘**。

3. **验收门禁**
   - `source/backend-final` 与 `benchmark` 双模块全量执行 `go test -race -count=1 ./...` 通过；
   - WAL 固定偏移覆盖写与 Batch Frame 的崩溃截断恢复、Porcupine 线性一致性、以及 `latency_journaling_margin` 最终 state hash 与基线完全一致（`command_errors=0`）。
