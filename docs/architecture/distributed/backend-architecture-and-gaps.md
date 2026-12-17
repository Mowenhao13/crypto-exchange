# 后端架构分层梳理、12 篇知识主题映射与当前项目缺口分析

> 本文档结合 12 篇后端工程实战主题，对照当前仓库（`source/backend-final/` 与 `deploy/k3s/`）代码实现，按后端架构层次梳理系统现状、明确当前缺口与后续需要决策的架构方案。

![分布式架构全景与后端知识体系映射](./system-architecture-panorama.svg)

![关键演进闭环：防超卖风控、高可用切主与可观测性串联](./ha-consistency-observability-flow.svg)

---

## 一、 分层梳理与当前项目结合分析

### L1. 接入与实时推送层（Gateway / Push / Resilience）

| 主题 | 核心要点 | 项目现状 | 欠缺与待思考方案 |
| :--- | :--- | :--- | :--- |
| **#5 8 种消息推送方案** | 短轮询、长轮询、SSE、WebSocket、MQTT、Web Push、自研 TCP/UDP 网关、第三方 SDK；选型四维：客户端类型、投递语义、离线存储、广播放大成本。 | 单体 `internal/gateway/http` 已接入 `internal/marketdata`（Snapshot + Delta + Seq 去重）与 `internal/privatedata`（Ready 边界 + Topic 订阅）双路 WebSocket，带 Ping/Pong 心跳与写锁。 | 1. 分布式版 `cmd/marketdata/main.go` 与 `cmd/privatedata/main.go` 目前仅是健康检查空壳，尚未订阅上游撮合/Kafka 事件流。<br>2. 多副本 WS 网关下的跨 Pod 连接路由与广播扇出方案（Kafka 广播 vs Redis Pub/Sub vs 按 UserID 一致性哈希）。<br>3. 弱网断线重连后基于 `Sequence` 的增量补齐/Snapshot 降级策略。 |
| **#7 一图看懂熔断器** | Closed / Open / Half-Open 三态状态机 + 滑动窗口统计失败率与慢调用率，通过快速失败防止级联雪崩。 | `sequencer` 已有有界 `IngressRing` + `InFlight` 过载拒绝（`ErrOverloaded`）；`matchingrpc.Server` 有 `maxInFlight` 信号量（`StatusOverloaded`）。 | 1. `cmd/gateway/main.go` 调用 `matchingrpc.Client.Send` 仅有硬编码 5 次 `sleep(100ms/150ms)` 重试，缺少**熔断器**保护（分片半死不活或 DERP 抖动时会拖垮网关协程）。<br>2. `matchingrpc.Client` 当前用单把 `sync.Mutex` 串行化单连接的读写，需改造为连接池或按 `RequestID` 多路复用。<br>3. 缺少 Gateway 入口侧按 User/API Key/IP 的分布式限流，以及非核心接口降级策略。 |

---

### L2. 服务治理与控制面（Control Plane / Discovery / Consensus）

| 主题 | 核心要点 | 项目现状 | 欠缺与待思考方案 |
| :--- | :--- | :--- | :--- |
| **#3 服务注册中心挂了，还能调通吗？** | 注册中心不参与业务数据流；短时靠本地缓存直连可通，长期遇节点变更则会失效；需理解 AP（Eureka/Nacos 临时）与 CP（ZK/etcd/Consul）的取舍。 | `cmd/gateway` 的 `shardRouter` 维护本地 `routes` 内存缓存，`ConfigStore` 用 `atomic.Pointer` 热加载配置，热路径零控制面 RPC；仅在初始化或 `NOT_LEADER`/`EPOCH_MISMATCH` 时回查 K8s `Lease`。 | 1. 控制面短暂不可达期间若发生切主，`gateway` 仅轮询下一候选 Pod 且沿用旧 `cur.epoch`；可结合响应中的 `CurrentEpoch` 与主动探测 `/readyz` 自动刷新路由。<br>2. `ConfigStore.StartFileWatcher` 存在，但是否需要引入 K8s `Watch` 应对紧急 `HALTED` 秒级生效仍待落位。 |
| **#12 etcd 原理与线上排障** | Client → gRPC → EtcdServer → Raft → WAL + bbolt（内存 B-Tree keyIndex + 磁盘 Revision）；ReadIndex 线性读；常见故障：`database space exceeded`、`wal_fsync` 抖动切主、`compacted` 断连。 | `deploy/k3s/control-etcd.yaml` 编排 3 节点 `etcd v3.5.17` 并采集 `:2381` 指标；业务控制面使用独立 etcd，K3s 仅负责编排与稳定寻址。 | 1. **路线统一**：已确定保留 3 节点独立 `control-etcd`，K3s 不再承担业务选主。<br>2. **运维缺口**：需补充 `--auto-compaction-retention`、定期 `defrag` 与 `mvcc_db_total_size_in_bytes` 告警；并防止控制面 WAL 与 `matching-core` WAL 争抢同一块宿主机磁盘 IOPS。 |

---

### L3. 风控、并发安全与分布式一致性（Risk / Concurrency / Consensus）

| 主题 | 核心要点 | 项目现状 | 欠缺与待思考方案 |
| :--- | :--- | :--- | :--- |
| **#10 加了锁为何还超卖** | 四大根因：锁在 `@Transactional` 内提前释放、隔离级别/快照读与无索引退化表锁、分布式锁粒度/主从丢锁/过期误删、非原子读写；数据库 `UPDATE ... WHERE stock > 0` 或单写者兜底。 | 单体 MySQL 层已有 `CHECK (available >= 0)` / `CHECK (frozen >= 0)`、`reservation_id` 幂等表与单写者 `Account` 状态机。 | **分布式高危漏洞**：`cmd/gateway/main.go`（`replicas: 2`）中每个 Pod 各自持有一份本地内存 `risk.NewShardedLedger(16)`！并发请求落到不同 Gateway Pod 会发生**跨 Pod 双花/超卖**，且 Gateway 重启即丢失冻结状态，也未打通成交后的分布式异步结算释放闭环。需将其独立为**按 `UserID` 分片的有状态风控账本服务（带 WAL/持久化和补偿机制）**。 |
| **#11 分布式系统（CAP/BASE/共识）** | P 必然存在，只能权衡 CP vs AP；理解线性一致（Linearizability）、顺序一致与最终一致（BASE）；通过 Raft/Paxos 与状态机复制保证容错。 | 核心撮合采用 **CP + Single-Writer + Epoch Fencing**，并通过 **TLA+** (`OrderLifecycle.tla`) 与 **Porcupine** (`internal/distributed/linearizability_test.go`) 校验；清算与行情走 **BASE**（Outbox + Kafka + `tradereconcile`）。 | 1. `internal/replication/replicator.go` 目前为纯异步推送，慢 Standby 触发 `default:` 直接丢帧（**RPO > 0**）；`history []Record` 在内存无限追加，缺少定期 Snapshot 截断与增量拉取。<br>2. 切主时未对比副本 `LastWALSeqID` 确保日志最全者当选，也未截断未提交尾部；`onStopped` 降级回调未重新拉起 `startStandby()`。<br>3. 需权衡 **2/3 Quorum 同步复制**（RPO=0）与 **异步低延迟**（适应跨机 DERP 68ms RTT）。 |
| **#2 转储中识别死锁环** | 从线程转储定位 `BLOCKED` 线程、建立“持有 → 等待”有向图寻找闭环，区分互斥死锁环与无限 `WAITING`/单向长阻塞。 | 核心撮合通过 Single-Writer 避免多锁交叉；`observability.go` 开启了 `/debug/pprof`（支持 `goroutine?debug=2`、`mutex`、`block`）。 | 1. 需开启可控采样的 `runtime.SetMutexProfileFraction` / `SetBlockProfileRate` 以便线上定位锁竞争。<br>2. 增加 `go_goroutines` 异常增长或请求卡死阈值告警，联动自动保存 goroutine dump，防 Channel 阻塞导致的“假死锁”。 |

---

### L4. 存储、连接池与查询性能（Storage / Connection Pool / Pagination）

| 主题 | 核心要点 | 项目现状 | 欠缺与待思考方案 |
| :--- | :--- | :--- | :--- |
| **#8 数据库连接池** | 池化复用省去建连开销；防连接泄漏与超时错配（`maxLifetime` 短于 DB `wait_timeout`）；公式 `CPU * 2 + 有效盘数`（SSD 通常 20~50）。 | `internal/storage/mysql/config.go` 设置了 `MaxOpenConns: 50`、`MaxIdleConns: 25`、`ConnMaxLifetime: 30m`、`ConnMaxIdleTime: 2m`。 | 1. 连接池参数硬编码，未按服务类型（`trade-consumers` 批写 vs `gateway` 点查）通过环境变量调优。<br>2. 缺少 `sql.DB.Stats()` 指标采集（`WaitCount`、`WaitDuration`、`InUse`、`Idle`）与连接获取上下文超时监控。 |
| **#6 深分页为何越翻越慢** | `OFFSET` 扫描丢弃前置行 + 非覆盖索引海量随机回表；应使用游标/Keyset 分页、延迟关联、限制最大页码或搜索引擎。 | `004_trade_events.sql` 与 `001_initial.sql` 已建 `(user_id, created_at, id)` 与 `(user_id, currency, id)` 复合索引，`009_ledger_hot_path_indexes.sql` 精简了写热路径冗余索引。 | 1. `FundingDAO.ListByUser` 与单体 `handleGetOrders` / `handleGetTrades` 直接全量返回，**无 `LIMIT` 与分页保护**。<br>2. 尚未为前端/API 提供基于 `(created_at, id)` 的**游标分页（Keyset Pagination）**查询历史成交与资金流水，大账户场景存在 OOM 与慢查询风险。 |

---

### L5. 可观测性与线上排障体系（Logging / Tracing / Metrics / Workflow）

| 主题 | 核心要点 | 项目现状 | 欠缺与待思考方案 |
| :--- | :--- | :--- | :--- |
| **#9 链路追踪原理** | `TraceID` + `SpanID` + `ParentSpanID` 构筑调用树，通过 W3C `traceparent` 跨进程/异步线程传播；结合头部/尾部采样平衡性能与成本。 | `observability.go` 已初始化 OTLP HTTP `TracerProvider` 与 W3C TextMapPropagator；单体 `server.go` 接入 `otelhttp.NewHandler`。 | 1. `cmd/gateway` 与 `cmd/matching-core` 均未启用 `otelhttp`。<br>2. `matchingrpc.Request`、`replication.Record` 与 Kafka 消息头**均未透传 `TraceParent`**，分布式链路在跨进程处彻底断裂。<br>3. 高并发微秒级撮合热路径需设计低开销采样（如入口 1% 头部采样 + 错误/慢请求尾部保留）。 |
| **#1 K8s 日志与链路追踪** | 容器写 `stdout/stderr` → Node `DaemonSet`（Promtail/FluentBit）采集 → Loki/ES + Jaeger/Tempo，核心是用 `TraceID` 打通日志与链路。 | `deploy/k3s/monitoring.yaml` 已部署 Prometheus + Grafana，指标维度齐全。 | 1. `deploy/k3s/monitoring.yaml` **缺少 Promtail（DaemonSet）+ Loki 与 Tempo/Jaeger**，仅有 Metrics 缺少 Logs 与 Traces 后端。<br>2. 无法在 Grafana 中通过 Exemplars 从 P99 延迟毛刺下钻到 Trace 与 Pod 日志。 |
| **#4 日志排查工作流** | 现象/时间窗捕获 → APM 找异常 Span 与 `TraceID` → 日志系统按 `TraceID` + JSON 字段秒级过滤 → 根因定位与止血复盘。 | 全局采用 `logrus`，但多为纯文本或散落字段，未关联请求上下文。 | 1. 需统一改造为 **JSON 结构化日志**输出至 `stdout`。<br>2. 增加 `logrus.Hook` 自动从 `context.Context` 提取 `trace_id`、`span_id`、`shard_id`、`order_id`，形成完整排障闭环。 |

---

## 二、 建议下一步优先级与思考清单

1. **P0（数据与资金安全）**：将 `risk.ShardedLedger` 从多副本 `cmd/gateway` 剥离，下沉为按 `UserID` 分片、可持久化的独立有状态风控账本服务，并打通“预冻结 → 撮合 → 异步结算/撤单释放”闭环，消除跨 Pod 超卖风险。
2. **P0（高可用与一致性闭环）**：统一控制面选型（K3s `Lease` vs `etcd`）；补齐 `replication` 的 Snapshot 截断、`idemCache` 持久化/淘汰、`onStopped` 降级重启 Standby，并明确 Quorum 同步 vs 异步复制的 RPO/延迟取舍。
3. **P1（全链路可观测与排障）**：打通 `gateway → matchingrpc → Kafka → trade-consumers` 的 `traceparent` 透传与 `logrus` JSON `trace_id` 注入，在 K3s 补全 `Promtail + Loki + Tempo`。
4. **P1（网关韧性与查询保护）**：为 `matchingrpc.Client` 引入多路复用与滑动窗口熔断器；为历史成交/资金/挂单接口补齐基于 `(created_at, id)` 的游标分页与 `sql.DBStats` 连接池监控；将 `cmd/marketdata` 和 `cmd/privatedata` 从骨架接入实时事件流。
