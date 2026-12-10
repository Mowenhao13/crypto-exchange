# 测试与诊断记录：Unified Command WAL 低速率 Replay (`20261210T110826Z`) `p99` 性能分析

- **测试日期**：2026-12-10
- **运行目录**：`/var/lib/crypto-exchange/nasdaq-multisymbol-soak/runs/20261210T110826Z`
- **代码分支 / Commit**：`codex/multi-symbol-nasdaq`（`HEAD=bcb71d6`）
- **采样时刻**：已运行 `4h 47m 30s`（`17,250 s`，服务运行中，无崩溃、无重启）
- **关联架构与修复方案**：`docs/architecture/storage/unified-wal-merge-and-lowrate-p99-diagnosis.md`

---

## 一、运行配置与核心业务指标

| 项目 | 数值 |
|---|---|
| Replay 速率与参数 | `-speed 1`、`-batch-size 128`、`-max-batch-commands 64`、`-batch-delay 10ms`、`-max-inflight-commands 4096` |
| Exchange 关键配置 | `EXCHANGE_UNIFIED_COMMAND_WAL=true`、`EXCHANGE_PERSISTENCE_SHARDS=32`、`EXCHANGE_ACCOUNT_COMPACT_BALANCE_PROJECTION=true`（`250ms`）、`GOGC=200`、`GOMEMLIMIT=4GiB` |
| 已执行命令数 | `19,088,942`（平均吞吐 `~1,107 cmd/s`） |
| 尝试次数 / 过载重试 / 失败 | `19,088,976` / `34` / **`0`** |
| Kafka 已发布成交 / 重试 / Cursor Lag | `129,342` / **`0`** / `214`（正常滚动窗口内） |
| 活跃订单 / 活跃市场数 | `65,532` 笔 / `7,611` 市场 |
| Account WAL Index vs Unified Command Index | `account_durable_index = 12,152`（非撮合初始化），`account_unified_command_index = 19,092,211` |
| Account Domain 错误 / Projection Lag / Outbox Backlog | **`0`** / **`0`** / **`0`** |
| 崩溃 / 竞态 / 服务重启 | **无崩溃、无服务重启** |

---

## 二、提交延迟分布（近 5 分钟 `100,184` 个 Batch）

| 延迟分桶 / 分位数 | 实测结果 | 备注 |
|---|---:|---|
| `<= 5 ms` | `6.28%` | 受 `Sequencer.CommitDelay=5ms` 影响 |
| `<= 10 ms` | `78.02%` | `p50 = 8.8 ~ 9.3 ms` |
| `<= 25 ms` | `94.98%` | 约 95% 批次正常完成 |
| `<= 100 ms` | `96.81%` | 约 3.2% 出现长尾 |
| `<= 250 ms` | `97.82%` | — |
| `<= 500 ms` | `99.17%` | 各 30s 窗口 **`p99 = 321 ~ 611 ms`** |
| `<= 1.0 s` | `99.86%` | — |
| `<= 2.5 s` | `100.00%` | 窗口峰值 **`max = 499 ~ 1,638 ms`** |

---

## 三、系统压力指标（遵循 `AGENTS.md` 测试规范）

### 3.1 内存占用与内存碎片（Exchange PID `4116208`）

| 指标 | 实测值 | 评估 |
|---|---:|---|
| 进程常驻内存 `RSS` / 峰值 `MaxRSS` | `2.81 GiB` / `2.80 GiB` | 相对仅 `65,532` 笔活跃订单明显偏高 |
| `HeapAlloc`（存活堆对象） | `1.15 GiB` | — |
| `HeapSys`（向 OS 申请的堆虚拟/常驻页） | `2.74 GiB` | 受 `186 MB/s` 瞬时分配冲击维持高位 |
| `NextGC` | `2.54 GiB` | 受 `GOGC=200` 与大堆基线影响 |
| 驻留堆碎片率 `(HeapSys - HeapAlloc) / HeapSys` | **`58.0%`**（采样区间 `57.1% ~ 58.0%`） | 高频大块临时切片（`286 KB`）导致大量 `HeapIdle` 页滞留 |
| Span 内部碎片率 | `~3.34%` | 正常 |
| 宿主机内存与 Swap | `Mem: 36/62 GiB used (1.2 GiB free, 25 GiB cache)`；**`Swap: 3.9/4.0 GiB used (98.6%)`** | **严重风险**：宿主机 Swap 接近耗尽 |

### 3.2 GC 回收稳定性与堆分配热点

- **GC 周期与停顿（最近 256 次 GC `PauseNs`）**：
  - `NumGC = 1,959`（平均每 `8.8 秒` 触发 1 次 GC）
  - `GCCPUFraction = 0.0011`
  - **STW 停顿**：`p50 = 0.28 ms`、`p90 = 0.44 ms`、`p99 = 0.62 ms`、`max = 0.81 ms`（**确认 STW 不是 500ms `p99` 的直接原因**）
- **累计堆分配（`TotalAlloc`）**：
  - 运行 `4.8h` 累计分配 **`3.22 TB`**（约 **`186 MB/s`** 垃圾分配速率！）
  - `app-heap-480.pprof`（4h 处 `2.46 TB` `alloc_space`）热点归因：
    1. **`49.17%`（`1.21 TB`）**：`internal/gateway/http.runOutboxConsumer`（`persistence.go:734`）循环内反复 `make([]engine.Event, 0, batchSize)`；
    2. **`46.19%`（`1.13 TB`）**：`internal/persistence/outbox.(*Outbox).readFollowerBatch` 每次读盘反复 `make([]Record, 0, limit)`；
    3. 其余全系统合计仅占 **`4.64%`（`0.12 TB`）**。

### 3.3 CPU 消耗分布（`app-cpu-480.pprof`）

核心 CPU 热点主要消耗在三类非核心撮合开销上：
1. **`runtime.gcBgMarkWorker`：`13.32%`**（由 `186 MB/s` 无效切片分配驱动的后台并发标记）；
2. **`outbox.writeCursor` / 目录与临时文件 `fsync`：`8.03%`**（32 分片 × 2 游标高频 `open+fsync+rename+dir fsync`）；
3. **`runtime.memclrNoHeapPointers`：`6.74%`**（每次分配 `286 KB` 切片清零内存）。

### 3.4 磁盘 I/O 与索引负担（`iostat -xz` 与 `/proc/<pid>/io`）

| 观察项 | 实测数据 | 归因分析 |
|---|---|---|
| `/dev/sda` 读速率 | **`91.4 ~ 94.6 MB/s`**（`811 ~ 854 r/s`，`r_await=2.17~3.20 ms`） | 3 个宿主机后台 **`kindnetd`** 进程持续读盘 **`160.95 MB/s`**（`46.37 + 69.87 + 44.71 MB/s`） |
| `/dev/sda` 写速率 | `22.0 ~ 49.8 MB/s`（`1,708 ~ 3,062 w/s`） | Exchange `4.48 MB/s` + ClickHouse `3.69 MB/s` + MySQL `1.01 MB/s` + Kafka/ext4 journal |
| `/dev/sda` Flush 频率 | **`558 ~ 910 flushes/s`** | Command WAL 自身仅 **`88.8 flushes/s`**；其余来自 32 分片 Outbox 持久化无用终态撤单事件（~500/s 逐条刷盘）+ `writeCursor` 双 `fsync` + 数据库刷盘 |
| 磁盘队列与利用率 | `aqu-sz = 2.67 ~ 3.91`，`%util = 39.0% ~ 56.4%` | 单块 QEMU 虚拟盘上高读带宽 + 高频 `jbd2` 元数据提交，导致 `Command WAL fdatasync` 偶发 `300 ms ~ 1.6 s` 阻塞 |
| 快照索引负担 | `snapshot_last_duration_seconds = 2.915 s`（每 30 分钟一次） | 内联写 32 分片快照 bundle 与 Account 快照，产生周期性尖峰 |

---

## 四、已归档标准 Profile 文件

遵循 `AGENTS.md`（不将完整 CPU 热点转储进应用日志，保存标准 `.pprof` 文件），本轮已从 `runs/20261210T110826Z/profiles/` 归档 4h 时刻的标准 profile 至本目录 `profiles/`：

- `profiles/app-cpu-480.pprof`（Exchange CPU profile）
- `profiles/app-heap-480.pprof`（Exchange Heap `alloc_space` / `inuse_space` profile）
- `profiles/soak-cpu-480.pprof`（ITCH Replay 客户端 CPU profile）
- `profiles/soak-heap-480.pprof`（ITCH Replay 客户端 Heap profile）

常用复查命令：
```bash
go tool pprof -top -cum docs/testing/2026-12-10-unified-wal-lowrate-p99/profiles/app-cpu-480.pprof
go tool pprof -top -alloc_space docs/testing/2026-12-10-unified-wal-lowrate-p99/profiles/app-heap-480.pprof
```

---

## 五、结论与后续行动项

1. **物理合并 WAL**：Command WAL 与 Account WAL 必须物理合并，以消除跨 WAL 崩溃恢复的线性一致性漏洞（详见 `docs/architecture/storage/unified-wal-merge-and-lowrate-p99-diagnosis.md` 第二节）。
2. **优先落地的 P0 性能优化**：
   - 复用 `runOutboxConsumer` 与 `outbox.readFollowerBatch` 缓冲切片（消除 `95.36%` 堆分配）；
   - Unified 模式下 Outbox 仅持久化 `EventKindTrade` 并关闭空转的 `clearing.Consumer` + 增加微批聚合窗口（消除 `~98.5%` 无效 Outbox 落盘）；
   - `outbox.writeCursor` 改用预分配双槽位 `pwrite+fdatasync` 且刷盘周期调至 `1s`（消除 ext4 `rename+dir fsync` 屏障）；
   - 隔离或停止宿主机 `kindnetd` 读盘干扰，释放 Swap 压力，并在生产/物理机部署中将 Command WAL 独立挂载至 NVMe。
