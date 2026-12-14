# 单体向分布式演进架构方案：单机 5 节点 etcd 控制面模拟与远期 Kubernetes 路线图

## 1. 核心结论、宿主机约束与设计原则

**核心结论：单体向分布式演进必须按延迟敏感度与状态模型分层推进；在当前开发宿主机不具备 Docker/sudo 权限的约束下，先以“单机非特权多进程 + 5 节点 etcd 控制面”完成真实的分布式进程拆分、分片协调、故障演练与线性一致性验证，再将已验证的进程边界与控制面契约平滑平移至多机/Kubernetes 生产环境。**

同时需要明确：**“容器化 + K8s”解决的是交付、隔离与编排问题，并不会自动将单体系统转化为分布式系统。** 演进必须严格遵循“先搭控制面与观测基线 -> 拆分进程与状态边界 -> 实现按交易对分片与主备高可用 -> 最后按需适配多机/K8s”的顺序。

### 1.1 当前宿主机环境约束与双载体策略

| 维度 | 当前宿主机约束 | 落地策略 |
| :--- | :--- | :--- |
| **容器权限** | 当前用户未加入 `docker` 组，无法运行 Docker / Docker Compose / kind / minikube | **当前阶段零容器依赖**：全部服务与 5 节点 etcd 均使用普通用户态二进制进程运行 |
| **系统权限** | 当前用户无 `sudo` 权限，无法写入 `/etc/systemd/system`、`/opt/`、挂载 Local PV，也无法使用需要 `CAP_NET_ADMIN` 的 `tc netem` / `iptables` | 二进制安装到 `$HOME/.local/bin`，数据与日志写入用户可写目录，采用独立端口段与用户态脚本管理；网络故障注入采用纯用户态 **Toxiproxy** |
| **集群与故障模拟** | 单台宿主机先完成分布式拓扑、Quorum 容错、弱网/分区、选主切换与脑裂防护验证；再平滑扩展至 3 节点 Tailscale 跨机集群 | **阶段 A（单机模拟）**：5 节点 etcd（Quorum=3）+ 多进程分片 + **Toxiproxy**；<br>**阶段 B（3 节点 Tailscale 实网）**：`mowenhao` + `halllo-max-studio` + `gpu3` 跨机部署（3 节点 etcd Quorum=2） |
| **远期演进** | 生产环境最终需跨物理机部署并统一运维编排 | 保留第 5 节与第 6 节的容器化/K8s 生产约束清单，确保单机模拟阶段的接口、指标与 Fencing 协议可无缝迁移 |

### 1.2 核心工程约束

本方案严格对齐仓库 [AGENTS.md](../../../AGENTS.md) 与 [CONTEXT.md](../../../CONTEXT.md) 的工程约束：

1. **四层架构边界清晰**：接入层（Gateway/Router）、交易路由与排序层（Sequencer/Router）、核心撮合层（Matching Core）、持久化与结算层（Persistence & Clearing）解耦，各层按性能特征独立进程化。
2. **etcd 严格限定在控制面（Control Plane）**：etcd 仅承担集群协调、选主租约（Lease / Epoch）、成员发现与低频元数据管理；**严禁**任何订单撮合热路径、WAL 日志、订单簿状态、资金流水或高频行情流经 etcd。
3. **有界队列与背压**：所有数据面队列与跨进程通道必须有界，并明确满载策略（阻塞背压、快速拒绝或降级丢弃），禁止无界增长。
4. **单写者与线性一致性**：同一交易对的撮合状态严格保持单写者（Single-Writer）串行语义；明确跨进程后的 `Admission`、`Sequencing Point` 与 `Submission Completion` 边界，主备切换与分片路由必须配合 Epoch Fencing 与 Porcupine 线性一致性验证。
5. **基线与可观测先行**：每次架构拆分或节点故障演练，必须先具备完整的监控面板与压测基线（吞吐、p50/p99/p999 延迟、内存占用、GC 稳定性、CPU/heap profile 与 etcd fsync/Raft 指标），并记录至 `docs/testing/`。

---

## 2. 现状盘点与目标拆分拓扑（控制面 / 数据面分离）

### 2.1 当前单体进程耦合点

目前 [source/backend-final/cmd/exchange/main.go](../../../source/backend-final/cmd/exchange/main.go) 将多类职责耦合在同一个 OS 进程中运行：

- 业务与存储服务：`internal/user`、`internal/account`、`internal/auth`、`internal/funding`、`internal/custody`
- 接入网关：`internal/gateway/http`
- 异步落盘消费者：在 `main.go` 中直接启动 ClickHouse 与 MySQL 的 Kafka `trade-events` 消费者
- 模拟流量组件：`internal/simulator`

这种形态下，网关连接突发、数据库消费者 GC/I/O 抖动会与核心撮合路径共享同一个 Go runtime 调度器与内存空间，既无法按模块独立扩缩容，也限制了按交易对分片的水平扩展与独立故障恢复能力。

### 2.2 目标拆分拓扑（Control Plane 与 Data Plane 严格隔离）

```text
================================================================================
                        CONTROL PLANE (低频协调与元数据，绝不入数据面热路径)
================================================================================
  +--------------------------------------------------------------------------+
  |             5-Node etcd Cluster (Quorum = 3, Tolerates 2 Failures)       |
  |  etcd-1 (:23791) | etcd-2 (:23792) | etcd-3 (:23793) | etcd-4 | etcd-5   |
  |  职责: 分片选主/Lease/Epoch | 服务注册与发现 | Symbol->Shard 路由表 | 运维开关 |
  +--------------------+------------------------+----------------------------+
                       | (异步 Watch / Lease 保活)       | (异步 Watch 路由表与成员)
                       |                                |
================================================================================
                        DATA PLANE (低延迟高频交易链路，直连通信)
================================================================================
                       v                                v
  +-----------------------------------+   +-----------------------------------+
  |      gateway / router (多实例)     |   |   marketdata / privatedata (多实例) |
  | (HTTP/WS/Auth/限流/本地路由缓存)    |   |   (L2 聚合行情 / 用户回报 fan-out)  |
  +-----------------+-----------------+   +-----------------+-----------------+
                    |                                       ^
                    | gRPC 流式 / 二进制 TCP / UDS (直连分片) |
                    v                                       |
  +---------------------------------------------------------+-----------------+
  |          matching-core 分片组 (按 Symbol 分片, 每分片 Single-Writer)         |
  |   Shard-0 (Primary + Epoch)  |  Shard-1 (Primary + Epoch)  |  Shard-N ... |
  |   Sequencer -> Engine -> Unified Command WAL (本地盘) -> Outbox -> Kafka   |
  +---------------------------------------------------------+-----------------+
                                                            |
                                                            v
                                             +-----------------------------+
                                             |     Kafka (trade-events)    |
                                             +--------------+--------------+
                                                            |
                    +---------------------------------------+--------------+
                    |                                                      |
                    v                                                      v
  +-----------------------------------+   +-----------------------------------+
  |  trade-consumers (ClickHouse/MySQL)|   |  clearing / tradereconcile /      |
  |  (按 trade_id 幂等写入, 水平扩展)   |   |  snapshotter (异步清算/对账/快照)  |
  +-----------------------------------+   +-----------------------------------+
```

---

## 3. 控制面设计：单机 5 节点 etcd 模拟集群

### 3.1 etcd 严格限定在“控制面（Control Plane）”的架构红线

etcd 基于 Raft 共识且每次写操作均需多数派落盘（`fsync`），其设计目标是**强一致、低吞吐、小体量的集群元数据与协调状态**，而非高吞吐交易数据总线。必须执行以下红线：

| 分类 | 具体内容 | 是否允许入 etcd | 原因与正确归属 |
| :--- | :--- | :---: | :--- |
| **分片选主与租约** | `matching-core` 分片 Primary 选举、短 TTL Lease 保活、递增 `Epoch / Fencing Token` 分配 | **允许** | 低频状态变更，需要线性一致的分布式协调原语 |
| **服务发现与成员注册** | `gateway`、`matching-core`、`marketdata`、`privatedata`、`trade-consumers` 实例地址、角色、版本与健康租约 | **允许** | 实例数量有限，通过 `Watch` 实时推送拓扑变更 |
| **分片路由表与元数据** | `Symbol -> ShardID -> Primary Endpoint + Epoch` 权威映射、分片迁移状态机（`ACTIVE`/`DRAINING`/`MIGRATING`）、交易对静态参数（tick/lot size） | **允许** | 变更频率极低（分钟/天级），由客户端本地内存缓存 + 异步 `Watch` 订阅 |
| **全局控制面开关** | 交易对暂停/恢复、只撤单模式（`cancel-only`）、紧急熔断开关、全局配置版本号 | **允许** | 需要全集群强一致收敛的控制指令 |
| **订单下单/撤单/改单热路径** | `Submit` 命令接收、定序（Sequencing）、撮合执行 | **严禁** | etcd Raft + fsync 会彻底摧毁微秒/毫秒级撮合延迟；由 `gateway -> matching-core` 直连处理 |
| **WAL 日志与成交事件** | Unified Command WAL、Trade Events、Outbox、订单簿 L2/L3 Snapshot | **严禁** | 高吞吐顺序写与大体积状态应由本地盘 WAL + 分片复制流 + Kafka + 对象/本地快照承载 |
| **账户余额与资金预冻结** | 用户可用/冻结余额、风控额度扣减 | **严禁** | 属于高频数据面强状态，应归属按 `UserID` 分片的内存账务/风控层与 MySQL 投影 |
| **高频缓存与会话** | JWT 缓存、分布式限流计数、WS Ticket、`client_order_id` 幂等缓存 | **严禁** | 属于低延迟高 QPS 辅助状态，见 [redis-integration-design.md](../gateway/redis-integration-design.md)，归属 Redis |

**运行时访问硬规则：**
1. **热路径零同步 etcd RPC**：`gateway` 路由下单时只读取本地原子替换（`atomic.Pointer`）的内存路由表；`Watch` 协程异步更新路由快照。
2. **控制面短暂不可用时数据面可降级存续**：当 etcd 发生短暂选主（百毫秒至秒级）时，已持有效路由缓存的节点不得阻塞或雪崩重试；分片主节点仅在 Lease 真正超时失活时主动降级（Step Down）并停止接单，避免脑裂。
3. **Key 体量与写入频率上限**：集群稳态 MVCC Key 数量控制在 `< 10,000`，控制面写 QPS 控制在 `< 200 req/s`（主要由 Lease KeepAlive 与偶发状态变更构成），在监控面板中作为红线持续观测。

### 3.2 为什么部署 5 节点集群

相比 3 节点（Quorum = 2，仅容忍 1 节点失效），**5 节点集群（Quorum = 3，容忍 2 节点同时失效）**具备以下关键工程价值：

1. **支持“滚动维护 + 意外故障”双叠加**：在模拟某控制面节点重启/升级（1 节点离线）期间，再注入另 1 个节点宕机或进程冻结（`SIGSTOP`），集群仍保持 Quorum = 3 不中断协调服务。
2. **支持真实分区与选主抖动演练**：可在单机上构造 `3 vs 2` 分区场景（例如冻结旧 Leader 及其 1 个 Follower，剩余 3 节点完成新主选举），完整验证 `matching-core` 的 Lease 失活、新主 Epoch 递增与旧主 Fencing 拦截。
3. **验证单机多 Raft 节点的磁盘 `fsync` 竞争基线**：5 个 etcd 实例共享本机存储时，WAL `fsync` 延迟更接近真实磁盘压力场景，便于提前暴露 I/O 干扰问题并隔离数据目录。

### 3.3 单机非特权 5 节点部署规划（无 Docker / 无 sudo）

#### 二进制获取与目录布局

所有文件均放置在当前用户可写目录下，不依赖 root 权限与容器运行时：

```text
~/.local/bin/
  ├── etcd                                          # 固定版本，建议 v3.5.x LTS（如 v3.5.17）
  ├── etcdctl
  ├── toxiproxy-server                              # 用户态 TCP 故障注入代理（弱网/分区测试，无需 sudo/tc/iptables）
  └── toxiproxy-cli
~/.local/share/crypto-exchange/etcd-cluster/        # 可通过 ETCD_CLUSTER_ROOT 重定向到独立数据盘用户目录
  ├── etcd-1/                                       # 节点 1 data-dir
  ├── etcd-2/                                       # 节点 2 data-dir
  ├── etcd-3/                                       # 节点 3 data-dir
  ├── etcd-4/                                       # 节点 4 data-dir
  ├── etcd-5/                                       # 节点 5 data-dir
  ├── logs/                                         # 各节点与 toxiproxy-server 日志及 PID 文件
  └── snapshots/                                    # 定期 etcdctl snapshot save 备份
```

> **磁盘隔离提示**：若本机存在独立磁盘或非撮合 WAL 挂载路径且当前用户可写，优先将 `ETCD_CLUSTER_ROOT` 指向独立存储，避免 5 个 etcd 实例的 `fdatasync` 与 `matching-core` 的 Unified Command WAL 争抢同一块 SSD 的写入队列。

#### 5 节点端口分配表（含 Toxiproxy 故障注入代理端口）

避开本机已占用端口（Grafana `3001`、MySQL `3306`、ClickHouse `8123/9000`、Prometheus `9090`、Kafka `9092/9093`、Kafka Exporter `9308`、Exchange/Replay/ReplayCtl `39090–39092`），使用 `23791–23905` 连续端口段；将 **Metrics HTTP 端口与 Client/Peer 端口彻底解耦**，确保 Prometheus 始终直连 `23811..23815`（绕过 Toxiproxy），在注入网络分区与黑洞时仍能完整观测选主与指标变化：

| 节点名 | Client 真实监听 | Client Proxy (Toxiproxy) | Peer 真实监听 | Peer Advertise / Proxy (Toxiproxy) | Metrics 直连 (`--listen-metrics-urls`) | Data Dir |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| `etcd-1` | `127.0.0.1:23791` | `127.0.0.1:23891` | `127.0.0.1:23801` | `127.0.0.1:23901` | `127.0.0.1:23811` | `$ETCD_CLUSTER_ROOT/etcd-1` |
| `etcd-2` | `127.0.0.1:23792` | `127.0.0.1:23892` | `127.0.0.1:23802` | `127.0.0.1:23902` | `127.0.0.1:23812` | `$ETCD_CLUSTER_ROOT/etcd-2` |
| `etcd-3` | `127.0.0.1:23793` | `127.0.0.1:23893` | `127.0.0.1:23803` | `127.0.0.1:23903` | `127.0.0.1:23813` | `$ETCD_CLUSTER_ROOT/etcd-3` |
| `etcd-4` | `127.0.0.1:23794` | `127.0.0.1:23894` | `127.0.0.1:23804` | `127.0.0.1:23904` | `127.0.0.1:23814` | `$ETCD_CLUSTER_ROOT/etcd-4` |
| `etcd-5` | `127.0.0.1:23795` | `127.0.0.1:23895` | `127.0.0.1:23805` | `127.0.0.1:23905` | `127.0.0.1:23815` | `$ETCD_CLUSTER_ROOT/etcd-5` |

- **Toxiproxy 控制 API 端口**：`http://127.0.0.1:8474`（支持 `toxiproxy-cli` 与 Go SDK `github.com/Shopify/toxiproxy/v2/client` 编程控制；性能基线压测时可切换到直连端口 `23791..23795` / `23801..23805`，故障演练模式统一经由 Toxiproxy 端口）。

#### 核心启动参数约定

- **集群引导**：`--initial-cluster-token=crypto-exchange-cp-v1`、`--initial-cluster-state=new`，列出全部 5 个 Peer URL。
- **存储配额与自动压缩**：
  - `--quota-backend-bytes=2147483648`（2 GiB 软上限；作为纯控制面，实际 DB 长期应 `< 100 MiB`，2 GiB 提供充裕告警缓冲）；
  - `--auto-compaction-mode=periodic --auto-compaction-retention=1h`（防止历史 MVCC revision 无限制膨胀）；
  - `--snapshot-count=10000`（控制 WAL 回放与快照频率）。
- **心跳与选举超时**：
  - 默认 `--heartbeat-interval=100`（100 ms）、`--election-timeout=1000`（1000 ms）；
  - 若单机高负载压测期间观察到磁盘 `fsync` p99 偶发超过 50 ms 引发误选主，可调整为 `heartbeat=200ms / election-timeout=2000ms`，但必须先排查磁盘争用并在测试报告中记录。
- **CPU 隔离建议**：使用普通用户态 `taskset -c <control-plane-cores>` 将 5 个 etcd 进程绑定到独立于 `matching-core` 热路径的 CPU 核，防止控制面与撮合引擎互相干扰。

### 3.4 控制面 Key Namespace 与 Epoch Fencing 协议

```text
/exchange/v1/
  ├── cluster/
  │   ├── config/global                  # 全局控制面配置（版本、维护开关）
  │   └── flags/trading-mode             # NORMAL / CANCEL_ONLY / HALTED
  ├── markets/
  │   └── <symbol>/meta                  # 交易对元数据（tick_size, lot_size, shard_id, status）
  ├── shards/
  │   └── <shard_id>/
  │       ├── leader/<lease_hex>         # concurrency.Election 选主 Key，CreateRevision 作为单调 Epoch
  │       ├── route                      # 权威路由记录: {primary_id, endpoint, epoch, state, updated_at}
  │       └── epoch                      # 已提交的最高 fencing epoch（用于重启后单调性校验）
  └── services/
      ├── gateway/<instance_id>          # Lease 绑定实例地址与健康元数据
      ├── matching/<shard_id>/<node_id>  # 分片候选节点注册（primary / standby）
      ├── marketdata/<instance_id>
      ├── privatedata/<instance_id>
      └── consumers/<group>/<instance_id>
```

**Epoch Fencing 防脑裂机制（关键）：**
- etcd 的 Lease 过期只能保证“控制面认为旧主已失活并选出新主”，**不能物理阻止因 GC STW、网络分区或 OS 调度卡顿的旧主进程在恢复后继续向本地 WAL 或下游发送过期消息**。
- 因此，每次分片选主成功时，必须将 etcd 分配的严格单调递增 `Epoch`（`Election` 的 `CreateRevision` 或经事务 CAS 递增的 `epoch` 版本号）嵌入：
  1. `matching-core` 的本地 Sequencer 状态与 WAL Segment/Record Header；
  2. `matching-core` 发往下游（Kafka Outbox / 复制备节点 / Gateway 响应）的协议头；
  3. 备节点/下游在校验到 `msg.Epoch < currentAcceptedEpoch` 时直接拒绝旧主写入，彻底封堵脑裂窗口。

### 3.5 弱网与网络分区测试方案（Toxiproxy）

在无 `sudo` 权限、无法使用 `tc netem` / `iptables` 的宿主机上，引入纯用户态 TCP 故障代理 **Toxiproxy** 作为全链路混沌网络测试引擎，专门用于验证 **Raft 选主稳定性、控制面分区容错与数据面防脑裂**。

#### 代理接入拓扑与观测隔离原则

```text
  [etcd-1..5 Peer 通信]  --(advertise :23901..23905)-->  [Toxiproxy (:8474)]  --(:23801..23805)-->  [etcd-1..5 Peer 监听]
  [gateway / matching]   --(client :23891..23895)----->  [Toxiproxy (:8474)]  --(:23791..23795)-->  [etcd-1..5 Client 监听]
  [gateway / standby]    --(数据面代理端口段)---------->  [Toxiproxy (:8474)]  --(真实监听端口)---->  [matching-core 分片]

  [Prometheus (:9090)]   ============== 直连 :23811..23815（绝不经过 Toxiproxy）==============>  [etcd-1..5 Metrics]
```

- **观测直连原则**：Prometheus 始终直连 `23811..23815` 抓取 `/metrics`，确保任意节点被 Toxiproxy 注入黑洞或分区时，Grafana 仍可实时捕捉该节点的 `is_leader`、`has_leader`、Peer RTT、Send Failures 与 Failed Proposals。
- **黑洞 (`timeout`) vs 断连 (`reset_peer` / `disable`)**：
  - `proxy.Disable()` 或 `reset_peer` 会立刻触发 TCP RST / `ECONNREFUSED`，客户端马上感知断连；
  - `timeout` toxic（`timeout=0`）会静默吞掉连接上的所有数据而不发送 FIN/RST，**最真实模拟交换机丢包、防火墙 DROP 与单向/双向网络黑洞**，是触发 Raft `election-timeout`、Lease 过期与真实脑裂窗口的关键手段。

#### 核心 Toxiproxy 故障场景与验证矩阵

| 场景编号 | 测试目标 | Toxiproxy 注入方式 | 预期行为与验收判据 |
| :---: | :--- | :--- | :--- |
| **T1** | **Leader 网络黑洞与 Raft 自动重选主** | 对当前 etcd Leader 的 Peer proxy（如 `etcd-peer-1`）与 Client proxy 注入 `timeout`（`timeout=0`，upstream+downstream） | 其余 4 节点在 `election-timeout`（~1s）后选出新 Leader，Term 递增；Grafana 中 `Leader Changes (15m)` 准确 +1、`Active Leader Count` 恢复为 `1`；解除 toxic 后旧 Leader 自动降级为 Follower 并追平日志，无分叉 |
| **T2** | **双节点同时隔离与失 Quorum 保护** | 依次对 2 个节点（含 Leader + 1 Follower）注入 `timeout` 黑洞；随后再隔离第 3 个节点 | 隔离 2 节点时集群维持 Quorum=3 且读写正常；隔离第 3 节点时立刻拒绝写请求并触发 `EtcdClusterQuorumLost` / `EtcdNoLeader` 告警；恢复节点后自动收敛、无已提交数据丢失 |
| **T3** | **弱网高延迟与抖动（抗误选主边界）** | 对 1–2 个节点或全部 Peer proxies 注入 `latency`（如 `50ms`、`150ms`、`350ms`）+ `jitter`（`50ms`）+ `bandwidth` / `slicer` 拆包 | 量化观测 `etcd_network_peer_round_trip_time_seconds`、`proposals_pending` 与误选主阈值；确认在低于 `election-timeout` 的轻度弱网下不发生选主抖动，超阈值后可预测降级 |
| **T4** | **控制面分区下的分片防脑裂（核心）** | **仅黑洞**某 `matching-core` Primary 到 etcd 的 Client proxy（保留该旧主与 `gateway` 之间的连通，模拟“旧主活着但失联控制面”） | 旧主 Lease TTL 超时后，etcd 为 Standby 选出新主并分配更高 `Epoch`；在旧主尚未感知或刚恢复的窗口内，并发向旧主与新主发单，旧主残留写入必须被 **Epoch Fencing** 100% 拦截，且 **Porcupine** 判定全历史线性一致 |
| **T5** | **数据面弱网、半开连接与重试幂等** | 在 `gateway -> matching-core` 及 `Primary -> Standby` WAL 复制代理上注入 `latency`、`timeout`（半开连接）与 `reset_peer` | 验证跨进程提交超时不违背 `Sequencing Point` / `Submission Completion` 语义、客户端重试不产生重复下单、有界队列正确触发背压而不 OOM |

- **测试自动化集成**：在 Go 集成测试与 Porcupine 线性一致性测试套件中直接调用 `github.com/Shopify/toxiproxy/v2/client` 编排 T1–T5 故障注入与恢复，确保每次测试均可复现，且全部测试日志、Prometheus 指标快照与性能对比归档至 `docs/testing/`。

### 3.6 3 节点 Tailscale 跨机分布式集群规划（`halllo-max-studio` / `mowenhao` / `gpu3`）

在完成单机 5 节点 etcd + Toxiproxy 验证后，真实跨机分布式集群将基于当前 Tailscale 账号下的三台 Linux 主机组建，所有跨机服务**仅绑定各自 Tailscale IPv4**（不暴露公网 `0.0.0.0`）。

#### 节点硬件与当前 Tailscale 网络实测基线

| 主机名 | Tailscale IPv4 | CPU / 内存规格 | 当前 Tailscale 实测状态 | 集群角色定位 |
| :--- | :--- | :--- | :--- | :--- |
| **`mowenhao`** *(当前机器)* | `100.110.246.22` | `16` 核 / `100 GiB`（约 `91 GiB` 可用） | 在线（本机），已运行 Prometheus `:9090`、Grafana `:3001`、MySQL、ClickHouse、Kafka、ITCH Replay | **控制面 + 观测与存储中心**：`etcd-1`、Prometheus/Grafana、MySQL/ClickHouse/Kafka、`trade-consumers`、`gateway`（本地调试入口） |
| **`halllo-max-studio`** | `100.106.231.42` | `32` 核 / `62 GiB` | 在线，当前经 `DERP(hmx)` 中继 RTT 约 `68 ms`（直连尚未建立） | **接入与热备节点**：`etcd-2`、`gateway` 主接入组、`marketdata`、`privatedata`、`matching-core` Standby 热备（或低延迟分片） |
| **`gpu3`** | `100.95.221.14` | `96` 核（部分负载）/ 约 `490 GiB` 可用 | 当前 `tailscale ping` 超时（需先恢复 Tailscale 在线与连通性） | **主力撮合算力池**：`etcd-3`、多交易对 `matching-core` 主分片组（`shard-0..N`，`taskset` 避开 GPU 训练核独占绑核） |

> **网络拓扑提示**：Tailscale 账号内另存在自建中继节点 `halllo-max-derp`（`100.97.75.84`），以及客户端 `halllomacbook-air`（`100.66.224.25`）；当前宿主机 `tailscale status` 提示 `--accept-routes=false`。上线前需确保三节点 `tailscale up` 在线并尽量打通 UDP `41641` P2P 直连。

#### 3 节点跨机 etcd 与服务部署架构

```text
  +-------------------------------+       Tailscale Mesh       +-------------------------------+
  | mowenhao (100.110.246.22)     | <========================> | halllo-max-studio             |
  | 16C / 100GiB                  |     (DERP ~68ms / P2P)     | (100.106.231.42) 32C / 62GiB  |
  | - etcd-1 (:2379/:2380/:2381)  |                            | - etcd-2 (:2379/:2380/:2381)  |
  | - Prometheus + Grafana (:3001)|                            | - gateway / marketdata        |
  | - MySQL / ClickHouse / Kafka  |                            | - privatedata                 |
  | - trade-consumers             |                            | - matching-core (Standby)     |
  +---------------+---------------+                            +---------------+---------------+
                  ^                                                            ^
                  |                     Tailscale Mesh                         |
                  +----------------------------+-------------------------------+
                                               |
                                               v
                            +-------------------------------------+
                            | gpu3 (100.95.221.14)                |
                            | 96C (部分负载) / ~490GiB 可用        |
                            | - etcd-3 (:2379/:2380/:2381)        |
                            | - matching-core Shards 0..N Primary |
                            |   (独立本地 WAL + 异步复制流)        |
                            +-------------------------------------+
```

#### Tailscale 跨机网络关键调优与防坑约束

1. **跨机 etcd 心跳与选举超时调优**：
   - 当前 `mowenhao <-> halllo-max-studio` 经 `DERP(hmx)` RTT 约为 `68 ms`。若保持单机默认的 `heartbeat=100ms / election-timeout=1000ms`，跨机抖动极易触发误选主。
   - **跨机 3 节点 etcd 强制参数**：`--heartbeat-interval=250`（250 ms）、`--election-timeout=2500`（2.5 s），Client/Peer/Metrics 统一绑定各自 Tailscale IP（标准端口 `2379` / `2380` / `2381`），Prometheus 从 `mowenhao` 抓取三台主机的 `:2381/metrics`。
2. **Quorum 容错边界（3 节点 vs 5 节点）**：
   - 3 节点跨机 etcd 的 Quorum = `2`，最多容忍 **1 台主机**离线或重启；若 `gpu3` 处于维护/离线状态，剩余 `mowenhao + halllo-max-studio` 虽可维持 Quorum，但已无容错冗余。因此生产/压测前必须确认三机均在线。
3. **跨机热路径亲和与异步 WAL 复制**：
   - 在 `~68 ms` DERP RTT 未优化为直连前，若 `gateway`（`halllo-max-studio`）跨机调用 `matching-core`（`gpu3`），单笔下单就会叠加 `68 ms+` 网络延迟；**高吞吐低延迟压测时应将 `gateway` 与主分片同机部署（如均在 `gpu3`）或先打通 Tailscale P2P 直连**。
   - `gpu3 (Primary) -> halllo-max-studio (Standby)` 的 WAL 复制流保持异步非阻塞，绝不让跨机 DERP 延迟拖慢主分片 `Sequencer` 热路径。
4. **CPU 隔离（针对 `gpu3` 部分负载场景）**：
   - `gpu3` 存在其他计算/GPU 负载，启动 `matching-core` 与 `etcd-3` 前须通过 `mpstat` / `lscpu` 识别空闲 NUMA 核，并使用 `taskset -c` 将撮合线程绑定至非 GPU/非训练占用核。

---

## 4. etcd 控制面监控体系与 Grafana 监控面板

监控配置遵循仓库“代码即唯一事实来源（Source of Truth）”规范，新增与更新的监控资产如下：

| 资产类型 | 仓库路径 | 说明 |
| :--- | :--- | :--- |
| **Grafana Dashboard** | [deploy/monitoring/grafana/dashboards/etcd-control-plane.json](../../../deploy/monitoring/grafana/dashboards/etcd-control-plane.json) | 独立 etcd 控制面监控面板（UID: `etcd-control-plane`，Datasource UID: `prometheus`） |
| **Prometheus 抓取配置** | [deploy/monitoring/prometheus/prometheus.yml](../../../deploy/monitoring/prometheus/prometheus.yml) | 新增 `job_name: etcd-control-plane`，抓取 `127.0.0.1:23811..23815`（`/metrics`） |
| **Prometheus 告警规则** | [deploy/monitoring/prometheus/rules/etcd-control-plane.yml](../../../deploy/monitoring/prometheus/rules/etcd-control-plane.yml) | 针对 Quorum 丢失、无主、频繁切主、fsync 尾延迟、提案失败/积压、DB 配额耗尽的告警规则 |
| **指标逐项文档** | [docs/monitoring/etcd-control-plane-metrics.md](../../monitoring/etcd-control-plane-metrics.md) | 每个 Panel 的 PromQL、健康阈值与故障排查手册 |

### 4.1 必须覆盖的核心监控维度

Grafana 面板 `etcd Control Plane (5-Node Cluster)` 分为 5 个分组行（Row），完整覆盖四大必选核心维度外加控制面边界守护：

| 监控分组 | 核心面板与关键指标（PromQL 数据源） | 告警 / 健康基线 |
| :--- | :--- | :--- |
| **1. 集群选主与成员健康**<br>*(Leader Election & Member Health)* | - 存活成员数与 Quorum 状态：`sum(up{job="etcd-control-plane"})`、`up{job="etcd-control-plane"}`<br>- 集群有主状态：`min(etcd_server_has_leader{job="etcd-control-plane"})`<br>- 当前 Leader 分布与唯一性：`etcd_server_is_leader{job="etcd-control-plane"}`<br>- 选主切换次数（15m）：`increase(etcd_server_leader_changes_seen_total{job="etcd-control-plane"}[15m])`<br>- Peer 网络 RTT p99 与发送失败率：`etcd_network_peer_round_trip_time_seconds_bucket`、`etcd_network_peer_sent_failures_total` | 存活节点 `< 3`（失 Quorum）或 `has_leader == 0` 立即 Critical；15 分钟内 Leader 切换 `>= 3` 次触发 Warning；节点 `< 5`（冗余下降）触发 Warning |
| **2. 磁盘落盘延迟 (fsync)**<br>*(Disk Fsync & Backend Commit Latency)* | - WAL fsync 延迟（p50 / p95 / p99）：`etcd_disk_wal_fsync_duration_seconds_bucket`<br>- Backend BoltDB Commit 延迟（p50 / p99）：`etcd_disk_backend_commit_duration_seconds_bucket`<br>- WAL 写入吞吐（B/s）：`rate(etcd_disk_wal_write_bytes_total[5m])` | WAL fsync p99 健康 `< 10ms`，`> 25ms` Warning，`> 100ms` Critical；Backend commit p99 健康 `< 25ms`，`> 50ms` Warning，`> 250ms` Critical |
| **3. Raft 共识与提案状态**<br>*(Raft Consensus & Proposals)* | - 提案提交与已应用速率：`rate(etcd_server_proposals_committed_total[5m])`、`rate(etcd_server_proposals_applied_total[5m])`<br>- Apply 积压差值：`etcd_server_proposals_committed_total - etcd_server_proposals_applied_total`<br>- 当前 Pending 提案数：`etcd_server_proposals_pending`<br>- 失败提案速率/计数：`increase(etcd_server_proposals_failed_total[5m])`<br>- 慢 Apply / 慢 ReadIndex：`rate(etcd_server_slow_apply_total[5m])`、`rate(etcd_server_slow_read_indexes_total[5m])` | `proposals_failed_total` 5m 内 `> 0` 触发 Warning/Critical；`proposals_pending > 5` 或 Apply Lag 持续 `> 500` 触发告警 |
| **4. 存储容量与 DB 大小**<br>*(Storage Capacity & DB Size)* | - DB 物理大小 vs 实际有效数据大小：`etcd_mvcc_db_total_size_in_bytes`、`etcd_mvcc_db_total_size_in_use_in_bytes`<br>- Quota 上限与配额使用率：`etcd_mvcc_db_total_size_in_bytes / etcd_server_quota_backend_bytes`<br>- DB 碎片空间与碎片率：`(total_size - in_use) / total_size` | 配额使用率 `> 70%` Warning、`> 85%` Critical（触及 100% 将触发 `NOSPACE` 写锁）；碎片率持续 `> 40%` 需执行滚动 `defrag` |
| **5. 控制面边界守护与单机资源占用**<br>*(Control-Plane Guardrails & Footprint)* | - MVCC Key 总数：`etcd_debugging_mvcc_keys_total`<br>- 活跃 Watcher 数：`etcd_debugging_mvcc_watcher_total`<br>- KV 读写速率（Put/Delete/Range）：`etcd_mvcc_put_total`、`etcd_mvcc_delete_total`、`etcd_mvcc_range_total`<br>- 单机 5 节点总内存 RSS、CPU 核数、Goroutines、打开 FD | 若 Key 数异常暴涨或 Put QPS 持续异常升高，说明存在**数据面逻辑误入 etcd**的架构违规；同时验证 5 节点总 CPU/RSS 不挤占撮合核心 |

### 4.2 监控面板导入与生效方式（兼容无 sudo 场景）

1. **方式 A：已有系统级 Grafana/Prometheus 同步（由管理员执行）**
   - 仓库 `deploy/monitoring/install-native.sh` 已同步更新，管理员执行一次 `sudo bash deploy/monitoring/install-native.sh` 即可将 `etcd-control-plane.json`、`prometheus.yml` 与 `rules/etcd-control-plane.yml` 部署到 `/opt/crypto-exchange/monitoring/` 并生效。
2. **方式 B：当前普通用户无 sudo 时的即时导入与用户态观测**
   - **导入已有 Grafana UI**：若当前拥有 Grafana 管理员账号，可在浏览器直接通过 **Dashboards -> New -> Import -> Upload dashboard JSON file** 上传 `deploy/monitoring/grafana/dashboards/etcd-control-plane.json`（数据源选择已有的 `Prometheus`）；注意该 Grafana 实例关闭了对 provisioned dashboard 的 UI 编辑，但不影响手动导入新面板或将仓库 JSON 交由管理员同步。
   - **纯用户态本地 Prometheus + Grafana（完全免 sudo）**：在无权修改 `/opt/crypto-exchange/monitoring/prometheus/prometheus.yml` 时，可使用系统中已安装的 `/usr/local/bin/prometheus` 二进制配合用户态配置文件启动一个仅监听非特权端口（如 `127.0.0.1:19090`）的本地 Prometheus 实例抓取 `23811..23815`，并通过独立用户态 Grafana（监听 `127.0.0.1:13001`，`provisioning` 直接指向仓库 `deploy/monitoring/grafana/`）查看完整实时曲线。

---

## 5. 各层组件的双载体部署策略（单机模拟 vs 远期 K8s）

| 系统分层 | 对应仓库模块 | 状态特征与延迟敏感度 | 阶段一：单机非特权模拟形态（无 Docker / 无 sudo） | 远期：多机 / K8s 生产形态 | 扩缩容与一致性策略 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **控制面协调层** | 5 节点 `etcd` 集群 | 强一致、低频元数据、对 fsync 敏感 | 5 个用户态 `etcd` 进程（`23791..23795`，独立 data-dir 与 metrics 端口） | 独立 5 节点物理机或专用 K8s `StatefulSet`（Local NVMe） | 固定奇数成员（5 节点），**严禁混入数据面流量** |
| **接入与业务网关** | `internal/gateway/http`、`internal/auth`、`internal/user`、`internal/account`、`internal/funding` | 无内存撮合状态，I/O 密集 | 多进程 `gateway` 实例（不同端口），启动注册至 etcd 并 `Watch` 路由表 | 容器化 + K8s `Deployment` + HPA | 按 QPS / CPU / 延迟水平扩展 |
| **行情与私有推送** | `internal/marketdata`、`internal/privatedata` | 长连接与 fan-out 密集，持可重建下游视图 | 独立用户态进程，通过 etcd 发现分片或消费 Kafka/Redis 流 | 容器化 + K8s `Deployment` | 按连接数与出口带宽水平扩展 |
| **异步消费与批处理** | `trade-consumers`、`internal/clearing`、`cmd/tradereconcile`、`cmd/snapshotter` | 吞吐优先，允许毫秒至秒级延迟 | 独立用户态消费者进程组，注册成员状态到 etcd | 容器化 + K8s `Deployment` / `CronJob` | 受 Kafka 分区数上限约束，按消费 Lag 扩缩容 |
| **核心撮合引擎** | `internal/sequencer`、`internal/engine`、`internal/persistence/wal`、`internal/persistence/outbox` | 内存强状态、单写者、对 p99/p999 极度敏感 | 按 Symbol 分片启动多个独立用户态 `matching-core` 进程（独立 WAL 目录 + `taskset` 绑核 + etcd Lease 选主） | **方案 A（混合裸机 `systemd`）** 或 **方案 B（K8s 专属节点池 `StatefulSet`）** | **按交易对分片扩展**，严禁同一分片多主并发写 |
| **存储与消息中间件** | MySQL、ClickHouse、Kafka、Redis | 磁盘与网络 I/O 密集 | 复用本机现有原生实例（`3306`/`8123`/`9092`） | 独立物理集群部署，与撮合核心磁盘/CPU 物理隔离 | 严禁与撮合 WAL、etcd data-dir 争抢同一物理盘 |

### 远期核心撮合层两种生产落地形态对比

1. **方案 A：混合部署（最稳妥、工业界常见）**
   - **架构**：网关、行情、私有流、Kafka 消费者、对账与监控组件容器化运行在 K8s；核心撮合分片与 5 节点 etcd 集群继续部署在专用宿主机/裸金属上，沿用类似 [deploy/systemd/crypto-exchange.service](../../../deploy/systemd/crypto-exchange.service) 的 `systemd` 托管。
   - **优点**：彻底消除容器运行时、CNI 网络与 K8s 节点插件对撮合热路径与 etcd fsync 的毛刺干扰，WAL 直写本地 NVMe。
2. **方案 B：全 K8s + 专用节点池（统一编排栈）**
   - **架构**：使用 `StatefulSet` 部署各交易对分片，调度到打有专属污点（Taint）的独立节点池，并严格执行第 6 节全部硬约束。

---

## 6. 远期 K8s 生产硬约束（保留准入清单）

当未来具备多机 K8s 环境并采用方案 B 运行核心撮合引擎时，必须满足以下硬约束（容器本身的 `namespace`/`cgroups` 开销极小，真正破坏尾延迟的是默认调度、网络与存储行为）：

| 风险维度 | 默认 K8s 行为的问题 | 强制约束与落地方案 |
| :--- | :--- | :--- |
| **CPU 调度与 CFS 限流** | 普通 `cpu limits` 触发 CFS quota throttling，导致单线程热路径被挂起数毫秒至数十毫秒；跨 NUMA 漂移破坏 L1/L2 缓存局部性。 | 1. Pod 设为 **Guaranteed QoS**（`requests == limits`，整数核）。<br>2. Kubelet 开启 `CPUManager=static` 与 `TopologyManager=single-numa-node`。<br>3. 节点 Taint + `nodeAffinity` 隔离到专属节点池。 |
| **WAL 与 etcd 磁盘 I/O 抖动** | 远程网络存储卷（Ceph/RBD、云盘 EBS）在底层拥塞时尾延迟极高，拖垮 `fdatasync` 落盘与 Raft 心跳。 | 严禁网络存储挂载撮合 WAL 与 etcd data-dir；必须使用 **Local PV** 绑定本地直连 NVMe SSD，且撮合 WAL 与 etcd 分盘。 |
| **网络转发开销** | Overlay 网络（VXLAN）与 `kube-proxy` iptables/IPVS 转发增加内核路径抖动。 | 撮合 Pod 开启 `hostNetwork: true` 或 Cilium eBPF host-routing；通过 **Headless Service** 或 etcd 服务发现直连分片。 |
| **单写者与防脑裂** | `Deployment` 滚动更新会产生新旧 Pod 并存双写，破坏单写者语义。 | 严禁 `Deployment`，改用 `StatefulSet` + `PodDisruptionBudget` + `SIGTERM` 优雅排空，并叠加 **etcd 控制面 Epoch Fencing**。 |

---

## 7. 控制面与编排层无法替代的三大分布式核心能力

无论是单机 5 节点 etcd 模拟集群还是未来的 K8s 集群，以下三项核心分布式问题必须在应用与协议层自行闭环：

### 7.1 单交易对高可用与线性一致性

etcd 仅负责控制面的主备选举与 Epoch 分配；单交易对数据面的零丢失切换与严格线性一致性仍需在核心撮合层实现：

- **冷恢复局限**：仅靠进程重启 -> 加载快照 -> 回放 WAL 恢复时间在秒级至分钟级；若发生进程卡顿/分区且旧主未及时退出，会产生双写风险。
- **正确做法**：
  - 数据面引入**分片级 WAL 复制/热备实时回放**（或嵌入式分片 Raft 复制状态机），由主节点把定序后的 Command WAL 同步到同分片 Standby 节点；
  - 切主时由 etcd 控制面通过 Lease + Election 授予递增 `Epoch`，所有数据面写路径与下游落盘点执行 **Epoch Fencing**，确保 `Sequencing Point` 严格单调；
  - 编写 Porcupine 线性一致性测试，验证在主节点强杀、进程 `SIGSTOP` 冻结、客户端重试并发期间，订单与成交历史严格满足线性一致性。

### 7.2 多交易对水平扩展（Sharding）

单个交易对（如 `BTC-USDT`）受 FIFO 价格-时间优先约束必须串行定序，水平扩展通过**按交易对（Symbol）分片**实现：

- **分片规划**：复用现有 `partition-plan.json` 思想，将超高频交易对独占分片、中低频交易对按权重聚合到共享分片；
- **控制面驱动路由**：`matching-core` 各分片主节点向 etcd 注册 `/exchange/v1/shards/<shard_id>/route`，`gateway` 通过 `Watch` 维护内存路由表并在收到 `EpochMismatch / NotLeader` 时主动刷新路由并按幂等策略重试。

### 7.3 跨分片账户资金一致性

当 `BTC-USDT` 与 `ETH-USDT` 分布在两个独立的 `matching-core` 进程时，同一用户共享的计价资产（如 `USDT`）存在跨分片并发竞争与超卖风险。必须在架构上择一落地：

1. **前置风控/账务中心预冻结（推荐优先落地）**：订单在进入各 Symbol 分片 `Sequencer` 之前，先在按 `UserID` 分区的 Account/Risk 服务完成可用余额校验与预冻结；撮合核心仅对已冻结订单撮合，成交/撤单事件再异步驱动结算与解冻。
2. **分区流水线架构（参考 `exchange-core` 模型）**：将“风控冻结（按 `UserID` 分片）”与“订单簿撮合（按 `Symbol` 分片）”拆成两个串行化阶段，通过有界消息通道衔接。

---

## 8. 分阶段演进路线与验收标准

按“**单机 5 节点 etcd 模拟先行 -> 全面验证分布式正确性与性能 -> 远期平移 K8s**”拆分为 5 个阶段：

### Phase 0：5 节点 etcd 控制面、Toxiproxy 故障底座与监控基线（单机无 Docker / 无 sudo）

- **任务**：
  - 用户态安装 `etcd`、`etcdctl`、`toxiproxy-server` 与 `toxiproxy-cli` 至 `~/.local/bin`；
  - 编写用户态 5 节点 etcd 集群启停、健康检查、快照与 Toxiproxy 代理初始化脚本（Peer `23901..23905 -> 23801..23805`、Client `23891..23895 -> 23791..23795`，Metrics `23811..23815` 直连）；
  - 导入 `deploy/monitoring/grafana/dashboards/etcd-control-plane.json` 面板，接入 Prometheus 抓取（`23811..23815`）与告警规则 `rules/etcd-control-plane.yml`。
- **验收标准**：
  - `etcdctl endpoint status --cluster` 与 `member list` 显示 5 节点健康、存在唯一 Leader；
  - 完成 Toxiproxy **T1（Leader 黑洞选主）、T2（双节点隔离与失 Quorum 恢复）、T3（弱网延迟/抖动）** 演练：隔离 1–2 节点期间集群保持读写可用并自动选出新主，Grafana 准确反映选主切换、成员健康、Peer RTT/失败率、fsync 延迟、Raft 提案与 DB 容量指标；隔离第 3 节点时准确触发 Quorum 告警，解除故障后自动收敛；
  - 记录本机 5 节点 etcd 在静默、控制面模拟负载及弱网/分区演练下的 fsync p99、选主恢复耗时、内存 RSS、CPU 消耗与 DB 大小至 `docs/testing/`。

### Phase 1：单体进程拆分与控制面基础接入

- **任务**：
  - 将 [cmd/exchange/main.go](../../../source/backend-final/cmd/exchange/main.go) 拆分为独立进程入口：`gateway`、`matching-core`、`marketdata` / `privatedata`、`trade-consumers`；
  - 实现轻量控制面 SDK（`internal/controlplane/etcd`）：封装成员 Lease 注册、优雅摘流、配置/路由本地缓存与异步 `Watch`（严格禁止数据面热路径直接读 etcd）；
  - 定义 `gateway -> matching-core` 跨进程协议（长连接 gRPC 流式或定长二进制 TCP/UDS），明确跨进程后的 `Admission`、`Sequencing Point`、重试幂等与有界队列背压。
- **验收标准**：
  - 复用 `benchmark/` 与 NASDAQ ITCH 单轮完整回放（`-loop=false`），对比“单体进程内调用”与“单机多进程拆分 + etcd 控制面”的吞吐、p50/p99/p999 延迟、内存占用、GC 停顿与 CPU/heap profile；
  - 证明撮合热路径在压测期间 etcd Put QPS、Key 数、fsync 延迟均保持控制面低水位，且全套 `go test -race ./...` 通过。

### Phase 2：多交易对分片（Sharding）与动态路由

- **任务**：
  - 单机启动多个 `matching-core` 分片进程（每分片独立 WAL/Snapshot 目录与独立 CPU 绑定），按交易对分片承接多市场流量；
  - 分片通过 etcd `concurrency.Election` 获取 `Primary` 角色与单调递增 `Epoch`，写入 `/exchange/v1/shards/<shard_id>/route`；`gateway` 通过 `Watch` 动态路由并在遇 `NotLeader` 时平滑重路由。
- **验收标准**：
  - 多分片并发压测下，单交易对保持严格 FIFO 单写者，多交易对整体吞吐随分片数线性提升；
  - 任意分片受控停机重启或切换端口后，`gateway` 在秒级内通过 etcd Watch 自动收敛新路由，无订单丢失或重复落盘。

### Phase 3：分片主备高可用、跨分片风控与 Porcupine 线性一致性验证

- **任务**：
  - 为 `matching-core` 分片增加 Standby 热备节点与 Command WAL 复制流，结合 etcd 选主与数据面 Epoch Fencing 实现自动/受控故障切换；
  - 实现按 `UserID` 分区的预冻结/清算闭环，支持同一用户在多交易对分片同时高频下单；
  - 基于 **Toxiproxy Go SDK** 搭建自动化弱网与网络分区混沌测试（覆盖 T4 控制面分区旧主存活、T5 数据面半开连接/重置/延迟抖动，并叠加进程 `SIGSTOP` 与双 etcd 节点隔离）。
- **验收标准**：
  - 使用 Porcupine 验证故障转移、弱网超时重试与并发下单期间全链路订单与资金状态的线性一致性；
  - 验证旧主在与 etcd 控制面网络分区（Toxiproxy `timeout` 黑洞）或被 `SIGSTOP` 后恢复时，其残留写请求被 **Epoch Fencing** 100% 拦截，零脑裂、零资金超卖；
  - 完整压测与故障恢复日志、内存碎片/GC/CPU profile 归档至 `docs/testing/`。

### Phase 4：3 节点 Tailscale 跨机实网部署（`mowenhao` + `halllo-max-studio` + `gpu3`）

- **前置检查**：
  - 恢复 `gpu3`（`100.95.221.14`）Tailscale 在线状态，使用 `tailscale ping` 验证 `mowenhao`、`halllo-max-studio`、`gpu3` 三节点间连通性与 P2P 直连打洞情况（记录 RTT 基线）。
- **任务**：
  - 在三台主机各自用户态部署 3 节点 etcd 集群（绑定 Tailscale IP `:2379/:2380/:2381`，设置 `--heartbeat-interval=250 --election-timeout=2500`），并更新 `mowenhao` 上的 Prometheus 抓取三台主机 `:2381/metrics`；
  - 按第 3.6 节拓扑在 `gpu3` 部署 `matching-core` 主分片组（`taskset` 避开已有负载核）、在 `halllo-max-studio` 部署 `gateway` / `marketdata` / `privatedata` 与 `matching-core` Standby 热备、在 `mowenhao` 部署 `trade-consumers` 与监控存储栈；
  - 执行跨机主备切换演练（断开 `gpu3` 上主分片进程或注入 `halllo-max-studio` 链路故障），验证跨机 Epoch Fencing 与热备接管。
- **验收标准**：
  - 三节点 etcd `endpoint status` 与 Grafana 面板显示 `3/3 UP`、单一 Leader 稳定、`WAL fsync p99 < 10ms`；
  - 跨机压测下记录 DERP vs P2P 直连的端到端延迟对比、跨机 WAL 复制滞后与切主恢复时长至 `docs/testing/`。

### Phase 5（远期）：多机容器化与 Kubernetes 迁移

- **任务**：
  - 当具备多机生产环境与容器权限后，将已拆分的进程打包为镜像，无状态层（`gateway`、`marketdata`、`privatedata`、`trade-consumers`）迁入 K8s `Deployment`；
  - 核心撮合分片与 5 节点 etcd 按第 5 节方案 A（裸机 `systemd`）或方案 B（K8s 专属节点池 `StatefulSet` + 第 6 节全部硬约束）落地。
- **验收标准**：
  - K8s 滚动更新期间订单不丢不重、推送平滑重连；
  - 撮合分片在目标生产载体上的 p99/p999 尾延迟不显著劣化于裸机基线。
