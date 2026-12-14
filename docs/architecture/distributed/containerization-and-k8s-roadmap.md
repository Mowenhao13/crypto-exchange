# 单体向分布式演进架构方案：3 节点 Tailscale K3s 控制面与分层数据面架构

## 1. 核心结论、集群拓扑与设计原则

**核心结论：去除独立 etcd 集群，仅保留 K3s 作为控制面（Control Plane），以当前 Tailscale 网络下的 `mowenhao`、`halllo-max-studio`、`gpu3` 三台主机作为 K3s Node 组建分布式集群。K3s 仅负责“初始节点发现、粗粒度分片选主与低频配置下发”；所有高频交易数据面（下单/撮合/WAL 复制/行情推送）全部通过 Pod 间 TCP/gRPC 直连完成，不经过 K3s API Server。**

### 1.1 3 节点 Tailscale K3s 集群节点规划

| K3s Node 主机名 | Tailscale IPv4 | CPU / 内存规格 | 实测网络状态 | K3s 角色与工作负载定位 |
| :--- | :--- | :--- | :--- | :--- |
| **`mowenhao`** *(当前机器)* | `100.110.246.22` | `16` 核 / `100 GiB`（约 `91 GiB` 可用） | 在线（本机） | **K3s Server (Control Plane)** + 观测/存储锚点：运行 Prometheus (`:9090`)、Grafana (`:3001`)、MySQL、ClickHouse、Kafka、`trade-consumers` |
| **`halllo-max-studio`** | `100.106.231.42` | `32` 核 / `62 GiB` | 在线，当前走 `DERP(hmx)` RTT 约 **`68 ms`** | **K3s Server/Agent**：运行 `gateway`、`marketdata`、`privatedata`、`matching-core` **Standby 热备 Pod**（`node-1`） |
| **`gpu3`** | `100.95.221.14` | `96` 核（部分负载）/ 约 `490 GiB` 可用 | 当前 `tailscale ping` 超时（上线前需恢复在线） | **K3s Server/Agent（专用撮合节点池）**：打专用节点标签/污点，运行 `matching-core` **Primary 主分片 Pod**（`node-0`） |

> **K3s 组网说明**：三台主机均通过 `--node-ip=<Tailscale-IP>` 与 `--flannel-iface=tailscale0`（或 Tailscale VPN 集成）组建 K3s 集群，控制面使用 K3s 内置机制（`--cluster-init` 组成 3 Server HA 或单 Server + 2 Agent），**不再维护额外的外部 etcd 集群**。跨节点 Pod 监听地址仅在 Tailscale 内网可达，不暴露公网 `0.0.0.0`。

### 1.2 核心工程约束

本方案严格对齐仓库 [AGENTS.md](../../../AGENTS.md) 与 [CONTEXT.md](../../../CONTEXT.md) 的工程约束：

1. **K3s 严格限定在控制面（Control Plane）**：K3s 仅承担初始节点发现（`StatefulSet` + `Headless Service` + `CoreDNS`）、粗粒度选主（`coordination.k8s.io/v1` `Lease`）与低频配置分发（`ConfigMap` / `Secret`）；**严禁**任何订单下单热路径、Sequencer 定序、WAL 日志、订单簿状态、账户余额或高频行情流经 K3s API Server。
2. **四层架构边界清晰**：接入层（Gateway）、交易路由与排序层（Sequencer）、核心撮合层（Matching Core）、持久化与结算层（Persistence & Clearing）解耦为独立 Pod/进程。
3. **有界队列与背压**：所有数据面队列与跨 Pod TCP/gRPC 通道必须有界，并明确满载策略（阻塞背压、快速拒绝或降级丢弃），禁止无界增长。
4. **单写者与线性一致性**：同一交易对的撮合状态严格保持单写者（Single-Writer）串行语义；明确跨进程后的 `Admission`、`Sequencing Point` 与 `Submission Completion` 边界，主备切换必须配合 `Epoch Fencing` 与 Porcupine 线性一致性验证。
5. **基线与可观测先行**：每次拆分或节点故障演练，必须保留完整压测日志与标准 CPU/内存 profile，对比吞吐、p50/p99/p999 延迟、分配次数与 GC 抖动，并归档至 `docs/testing/`。

---

## 2. 现状盘点与目标拆分拓扑（K3s 控制面 / 直连数据面）

### 2.1 当前单体进程耦合点

目前 [source/backend-final/cmd/exchange/main.go](../../../source/backend-final/cmd/exchange/main.go) 将多类职责耦合在同一个 OS 进程中运行：

- 业务与存储服务：`internal/user`、`internal/account`、`internal/auth`、`internal/funding`、`internal/custody`
- 接入网关：`internal/gateway/http`
- 异步落盘消费者：在 `main.go` 中直接启动 ClickHouse 与 MySQL 的 Kafka `trade-events` 消费者
- 模拟流量组件：`internal/simulator`

这种形态下，网关连接突发、数据库消费者 GC/I/O 抖动会与核心撮合路径共享同一个 Go runtime 调度器与内存空间，既无法按模块独立扩缩容，也限制了按交易对分片的水平扩展与独立故障恢复能力。

### 2.2 目标拆分拓扑

```text
================================================================================
         CONTROL PLANE: K3s (mowenhao / halllo-max-studio / gpu3 via Tailscale)
         职责严格限定: 初始节点发现 + 粗粒度选主 + 低频配置下发 (绝不入热路径)
================================================================================
  +--------------------------------------------------------------------------+
  |  1. StatefulSet + Headless Service (clusterIP: None) + CoreDNS           |
  |     -> Pod 固定序号与域名: matching-s0-0.matching-hs / matching-s0-1...   |
  |  2. coordination.k8s.io/v1 Lease + client-go leaderelection              |
  |     -> 分片粗粒度选主与 leaderTransitions (Epoch)                         |
  |  3. ConfigMap / Secret (Kubelet 文件热更新 / K8s Watch API)               |
  |     -> Symbol->Shard 映射、tick/lot 静态元数据、交易开关 (NORMAL/HALTED)   |
  +--------------------+------------------------+----------------------------+
                       | (仅初始化/低频 Watch/文件热加载，热路径零 K8s API RPC)
================================================================================
         DATA PLANE: Pod 间基于 CoreDNS 解析直连 TCP/gRPC (低延迟高频交易链路)
================================================================================
                       v                        v
  +-----------------------------+   +-----------------------------------------+
  |  gateway (Deployment)       |   |  marketdata / privatedata (Deployment)  |
  |  (HTTP/WS/Auth/限流/预冻结)  |   |  (L2 聚合行情 / 用户回报 WS fan-out)     |
  +--------------+--------------+   +--------------------+--------------------+
                 |                                       ^
                 | CoreDNS 解析 Pod IP 直连 (TCP/gRPC)    |
                 | 例: matching-s0-0.matching-hs:41001    |
                 v                                       |
  +------------------------------------------------------+--------------------+
  |   matching-core (StatefulSet, 每分片 Single-Writer + Local PV WAL)         |
  |   +----------------------------------+   +-----------------------------+  |
  |   | matching-s0-0 (Primary, Epoch N) |-->| matching-s0-1 (Standby 热备) |  |
  |   | Sequencer -> Engine -> Local WAL |   | 异步 WAL 复制流 + 热备订单簿  |  |
  |   +----------------+-----------------+   +-----------------------------+  |
  +--------------------+------------------------------------------------------+
                       |
                       v
        +-----------------------------+
        |     Kafka (trade-events)    |
        +--------------+--------------+
                       |
                       v
        +--------------------------------------+
        |   trade-consumers (Deployment)       |
        |   ClickHouse / MySQL 幂等落盘         |
        +--------------------------------------+
```

---

## 3. K3s 控制面五大核心设计（取代独立 etcd）

### 3.1 `StatefulSet` 固定序号与稳定身份

撮合分片组 `matching-core` 严禁使用 `Deployment`（滚动更新会先起新 Pod 再删旧 Pod，引发双写脑裂），必须使用 **`StatefulSet`** 部署：

- **固定序号与主机名**：每个分片的 `StatefulSet` 副本数设为 `2`（`replicas: 2`），Pod 自动获得固定序号与主机名，例如：
  - `matching-s0-0`：默认调度至 `gpu3`（主节点候选，挂载固定 `Local PV`）
  - `matching-s0-1`：默认调度至 `halllo-max-studio`（热备节点候选，挂载独立 `Local PV`）
- **身份与状态绑定**：即使 Pod 因故障被 K3s 重建，其名称（`matching-s0-0`）、序号（`0`）和关联的 `volumeClaimTemplates` 持久卷（WAL 与快照目录）保持不变，确保重启后基于同一份 WAL 恢复并继续担任同一角色。

### 3.2 `Headless Service` (`clusterIP: None`) + `CoreDNS` 直连

为了彻底消除 `kube-proxy` iptables/IPVS 负载均衡与 ClusterIP 转发开销，同时避免交易路径依赖 K8s API 查询：

- 为撮合分片组定义 `Headless Service`（`spec.clusterIP: None`），例如 `matching-hs`：
  - 每个 Pod 自动获得稳定的 DNS 记录：`<pod-name>.matching-hs.<ns>.svc.cluster.local`（简写 `matching-s0-0.matching-hs`、`matching-s0-1.matching-hs`）。
- **直连通信**：
  - `gateway` 通过 `CoreDNS` 解析当前主 Pod 的域名（如 `matching-s0-0.matching-hs:41001`）直接获取对端 Pod IP，建立长连接 TCP/gRPC 直连池（缓存 IP 并在连接异常或收到 `NOT_LEADER` 时重新解析/切换对端序号）。
  - `Standby`（`matching-s0-1`）直接通过 `matching-s0-0.matching-hs:42001` 连接主节点拉取异步 WAL 复制流。

### 3.3 K8s 原生 `Lease`（`coordination.k8s.io/v1`）+ `client-go` 粗粒度选主

去除外部 etcd 后，分片主备选举直接调用 K8s 原生的 **`Lease` 资源（`coordination.k8s.io/v1`）**，使用 Go 官方 **`k8s.io/client-go/tools/leaderelection`** 包开箱即用：

- **粗粒度选主模型**：
  - 每个交易对分片对应一个 K8s `Lease` 对象（如 `matching-shard-0-leader`），`Lease.spec.holderIdentity` 记录当前主 Pod 名称（如 `matching-s0-0`）。
  - `leaderelection.RunOrDie` 在后台自动执行租约创建、抢占与续期（`RenewDeadline` / `LeaseDuration`）。
  - 只有 `OnStartedLeading` 回调触发后，`matching-core` 才开启 `matchingrpc` 写服务；一旦 `OnStoppedLeading` 触发，立即停止接单并摘流。
- **结合 `Epoch Fencing` 防脑裂（关键）**：
  - K8s `Lease` 是粗粒度选主（秒级租约，如 `LeaseDuration=10s`、`RenewDeadline=7s`、`RetryPeriod=2s`），**不能**靠它物理阻止卡顿后苏醒的旧主向客户端或备节点发包。
  - 因此，每次 `OnStartedLeading` 生效时，读取当前 `Lease.spec.leaderTransitions`（单调递增的切主次数 + 1，或叠加当前时间戳高位）作为严格单调递增的 **`Epoch`**，并在数据面 `matchingrpc` 协议头、WAL 复制流与网关请求中强制执行 **Epoch Fencing**。
- **网关路由收敛**：`gateway` 无需高频轮询 K8s API；本地缓存已知的 `matching-s0-0` / `matching-s0-1` 域名列表，正常只走直连 TCP；仅在初始化或收到 `NOT_LEADER` / 断连时，向 K8s `Lease`（或对端探测）确认当前 `holderIdentity` 并切换直连域名。

### 3.4 `ConfigMap` / `Secret` 配置管理与热更新

低频配置与敏感凭证彻底从自建控制面迁移到 K8s 原生资源：

- **`ConfigMap` 挂载 + Kubelet 自动热更新**：
  - 分片静态映射表（`Symbol -> ShardID -> HeadlessDNS`）、交易对参数（`tick_size`、`lot_size`）及全局交易开关（`NORMAL` / `CANCEL_ONLY` / `HALTED`）写入 `ConfigMap` 并挂载到 Pod 目录（如 `/etc/exchange/config/`）。
  - Kubelet 会周期性自动同步 `ConfigMap` 挂载文件（原子 symlink 替换）；应用层通过 `fsnotify`（或轻量文件指纹检查）异步重载到内存 `atomic.Pointer`，**热路径零同步 I/O、零 K8s API 调用**。
  - 若需要秒级即时生效的紧急熔断开关，可选通过 `client-go` `Watch` API 监听指定 `ConfigMap` 的变更事件异步刷新 `atomic.Pointer`。
- **`Secret` 管理凭证**：MySQL/ClickHouse/Kafka 账号密码、JWT 签名密钥与 API Key 加密盐统一放入 K8s `Secret` 挂载或环境变量注入。

### 3.5 K3s 严格限定为“控制面”的边界红线

| 分类 | 具体内容 | 是否经过 K3s API | 说明 |
| :--- | :--- | :---: | :--- |
| **初始节点发现** | `StatefulSet` 固定 Pod 名 + `Headless Service` + `CoreDNS` 解析 | **仅启动/重连解析** | 解析结果缓存在本地连接池 |
| **粗粒度选主** | `coordination.k8s.io/v1` `Lease` 抢占与续期 | **仅低频后台协程** | 常规 `RetryPeriod = 2s`，不进下单链路 |
| **配置与开关** | `ConfigMap` / `Secret` 挂载热更新或 `Watch` | **仅低频异步更新** | 内存中 `atomic.Pointer` 无锁读取 |
| **下单/撤单/定序/撮合** | `gateway -> matching-core` RPC 请求与回报 | **严禁** | 走 CoreDNS 解析后的 Pod IP 直连 TCP/gRPC |
| **WAL 与主备复制** | Unified Command WAL 落盘、Primary -> Standby 流式复制 | **严禁** | 本地盘 `Local PV` + Pod 间直连 TCP |
| **账户资金与高频缓存** | 跨分片预冻结账本、限流、JWT 缓存 | **严禁** | 归属内存分区账本 / Redis |

### 3.6 3 节点 Tailscale K3s 网络约束与 Toxiproxy 混沌测试

1. **Tailscale DERP 延迟适配**：
   - 实测 `mowenhao <-> halllo-max-studio` 经 `DERP(hmx)` RTT 约 **`68 ms`**；在打通三节点 P2P 直连（UDP `41641`）前，跨节点 `Lease` 选主参数必须调宽（例如 `LeaseDuration=15s, RenewDeadline=10s, RetryPeriod=2s`），防止 DERP 抖动触发频繁误切主。
   - **同机亲和优先**：压测阶段建议将核心撮合 Primary（`node-0`）与高并发 `gateway` 优先调度至 `gpu3`（96 核 / 490G 内存，`taskset` 避开已有负载核），减少跨 `68 ms` DERP 链路带来的尾延迟。
   - **异步热备复制**：`gpu3 (Primary) -> halllo-max-studio (Standby)` 的 WAL 复制流保持异步非阻塞，不被跨机 RTT 阻塞主分片撮合热路径。
2. **弱网与分区测试（Toxiproxy）**：
   - 继续复用项目现有的 **Toxiproxy** 故障注入方案：在 `gateway -> matching-core` 直连代理与 `Primary -> Standby` WAL 复制代理上注入 `timeout=0`（黑洞/半开连接）、`latency` + `jitter` 和 `reset_peer`，结合 **Porcupine** 线性一致性校验，验证 K3s `Lease` 粗粒度切换 + 数据面 `Epoch Fencing` 在脑裂窗口下的零双写与零超卖。

---

## 4. 各层组件在 K3s 上的部署形态总表

| 系统分层 | 对应仓库模块 | 状态特征与延迟敏感度 | K3s 部署资源类型 | 调度与网络策略 |
| :--- | :--- | :--- | :--- | :--- |
| **控制面（K3s 原生）** | `internal/controlplane/k8s` (`Lease` + `ConfigMap`) | 低频、粗粒度协调 | K3s `Lease` + `ConfigMap` + `Secret` + `Headless Service` | **严禁混入任何数据面流量** |
| **接入与业务网关** | `cmd/gateway`、`internal/gateway/http`、`internal/auth`、`internal/risk` | I/O 密集、持无锁路由缓存 | K3s `Deployment` + `Service` | 可水平扩展，通过 `CoreDNS` 直连分片 Pod |
| **行情与私有推送** | `cmd/marketdata`、`cmd/privatedata` | 长连接与 fan-out 密集 | K3s `Deployment` | 按连接数水平扩展 |
| **异步消费与批处理** | `cmd/trade-consumers`、`cmd/tradereconcile`、`cmd/snapshotter` | 吞吐优先 | K3s `Deployment` / `CronJob` | 调度至 `mowenhao` 就近写入 MySQL/ClickHouse |
| **核心撮合引擎** | `cmd/matching-core`、`internal/sequencer`、`internal/engine`、`internal/replication` | 内存强状态、单写者、尾延迟极度敏感 | K3s **`StatefulSet`** + **`Headless Service`** | 专用节点打标（`gpu3`/`halllo-max-studio`），配合第 5 节硬约束 |
| **存储与消息中间件** | MySQL、ClickHouse、Kafka | 磁盘与网络 I/O 密集 | 沿用 `mowenhao` 原生部署（或独立专用节点） | 与撮合核心物理隔离 |

---

## 5. 核心撮合 `StatefulSet` 运行在 K3s 上的性能与一致性硬约束

容器本身（Linux `namespace` + `cgroups`）几乎不带来计算损耗；破坏尾延迟的是默认调度、网络与存储行为。`matching-core` `StatefulSet` 必须满足以下硬约束：

| 风险维度 | 默认 K8s/K3s 行为的问题 | 强制约束与落地方案 |
| :--- | :--- | :--- |
| **CPU 调度与 CFS 限流** | 非整数或普通 `cpu limits` 会触发 CFS quota throttling，引发毫秒级调度毛刺；跨 NUMA 漂移破坏缓存局部性。 | 1. Pod 设为 **Guaranteed QoS**（`requests == limits`，整数核）。<br>2. Kubelet 开启 `CPUManager=static` 与 `TopologyManager=single-numa-node`。<br>3. `gpu3` 上通过节点污点/核预留避开 GPU 计算负载。 |
| **WAL 磁盘 I/O 抖动** | 远程网络存储卷尾延迟极高，拖垮 `fdatasync`。 | 严禁网络存储挂载 WAL；使用 K3s **Local Path Provisioner / Local PV** 绑定本地直连 NVMe SSD。 |
| **网络转发开销** | Overlay 网络与 `kube-proxy` iptables 转发增加路径长度。 | 通过 **Headless Service + CoreDNS** 直连 Pod IP；高并发场景可选开启 `hostNetwork: true` + `dnsPolicy: ClusterFirstWithHostNet`。 |
| **单写者与防脑裂** | `Deployment` 会导致新旧 Pod 并存双写；粗粒度 `Lease` 存在租约过期窗口。 | 1. 强制使用 **`StatefulSet`**（有序启停）+ `PodDisruptionBudget`。<br>2. 叠加数据面 **`Epoch Fencing`**（基于 `Lease.spec.leaderTransitions`）+ `SIGTERM` 优雅排空。 |

---

## 6. 无法由 K3s 替代的三大分布式核心能力

1. **单交易对高可用与线性一致性**：K3s `StatefulSet` + `Lease` 只提供秒级粗粒度选主与 Pod 重建；数据面必须由 `internal/replication` 异步热备复制流保持订单簿实时温热，并由 `Epoch Fencing` + **Porcupine** 保证故障切换期线性一致。
2. **多交易对水平扩展（Sharding）**：按交易对（Symbol）拆分为多个 `StatefulSet` 分片（如 `matching-s0` 负责 `BTC-USDT`，`matching-s1` 负责 `ETH-USDT`），由 `ConfigMap` 定义映射，`gateway` 通过 `CoreDNS` 直连对应分片。
3. **跨分片账户资金一致性**：通过按 `UserID` 分区的 `internal/risk.ShardedLedger` 在下单进入各 Symbol 分片前完成预冻结与幂等校验，成交后再异步结算解冻，防止跨分片资金超卖。

---

## 7. 分阶段演进路线（基于纯 K3s 控制面）

### Phase 1（已完成基线）：服务拆分、协议、复制流与跨分片风控
- 已完成 `cmd/gateway`、`cmd/matching-core`、`cmd/marketdata`、`cmd/privatedata`、`cmd/trade-consumers` 进程拆分，`internal/matchingrpc`（含 Epoch Fencing 与有界准入）、`internal/replication`（Primary-Standby WAL 流）、`internal/risk`（按 `UserID` 分区预冻结），并通过 Porcupine 与 Toxiproxy 验证。

### Phase 2：控制面切换为 K3s 原生实现（移除 etcd 依赖）
- **任务**：
  - 新增 `internal/controlplane/k8s` 替代 `internal/controlplane/etcd`：
    - 基于 `k8s.io/client-go/tools/leaderelection` 操作 `coordination.k8s.io/v1` `Lease` 实现分片粗粒度选主，提取 `leaderTransitions` 生成单调 `Epoch`；
    - 实现 `ConfigMap` 挂载文件热重载（`fsnotify` + `atomic.Pointer`）与可选 `Watch` API 监听，零热路径 K8s RPC；
  - 移除 `deploy/etcd/` 与 `internal/controlplane/etcd` 对独立 etcd 的运行时依赖，更新 `gateway` 为基于 `Headless Service + CoreDNS` 的分片域名直连池。
- **验收标准**：
  - 单元测试与 `-race` 校验通过，确认数据面热路径零 K8s API 调用。

### Phase 3：3 节点 Tailscale K3s 集群搭建与 `StatefulSet` 部署
- **任务**：
  - 恢复 `gpu3`（`100.95.221.14`）在线状态并尽量打通三机 P2P 直连；
  - 在 `mowenhao`、`halllo-max-studio`、`gpu3` 上安装 K3s（绑定 Tailscale IP，`--flannel-iface=tailscale0`）；
  - 编写 K8s Manifests（`StatefulSet`、`Headless Service`、`ConfigMap`、`Secret`、`Role/RoleBinding` 授权读写 `Lease` 与 `ConfigMap`），部署全套服务到 3 节点 K3s 集群。
- **验收标准**：
  - `kubectl get nodes,pods -o wide` 显示三节点就绪，`matching-s0-0.matching-hs` 与 `matching-s0-1.matching-hs` 可通过 `CoreDNS` 稳定互解析并建立直连。

### Phase 4：跨机故障演练、Toxiproxy 弱网测试与全链路压测
- **任务**：
  - 在 3 节点 K3s 集群上执行 Pod 强杀（`kubectl delete pod matching-s0-0 --force`）、节点隔离与 Toxiproxy 弱网注入；
  - 配合 `Porcupine` 验证切主期间全历史线性一致性与跨分片资金守恒；
  - 对比跨机 `DERP` vs `P2P` 直连的吞吐、p50/p99/p999 延迟、内存与 GC 指标并归档至 `docs/testing/`。
