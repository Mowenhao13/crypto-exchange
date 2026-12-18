# K3s 与 etcd 控制面职责划分

## 1. 结论

本项目采用**混合控制面**，不再二选一：

- **K3s 管基础设施编排与稳定寻址**：`StatefulSet`、`Headless Service`、CoreDNS、Pod 重建、Local PV、节点调度。
- **etcd 管业务控制状态**：分片选主、Lease 续约、全局单调 `Epoch`、权威路由、交易开关和低频市场元数据。

K3s 与 etcd 不是替代关系。K3s 自身可能使用 Kine/SQLite 或内嵌 etcd 保存 Kubernetes 对象，但这与业务控制面使用的**独立 etcd 集群**是不同数据域。业务服务不得通过 Kubernetes `Lease` 或 `ConfigMap` 承担强一致选主、Fencing 或交易开关。

核心边界：

```text
K3s:  Pod 在哪里运行、叫什么、如何通过 DNS 找到
etcd: 哪个 Pod 是 Leader、当前 Epoch 是多少、订单应路由到哪里、交易是否允许
数据面: 订单 / 撮合 / WAL / 成交事件，只走 Pod TCP/gRPC，不进 etcd
```

## 2. 为什么不能把业务控制面继续放在 K3s API 上

| 维度 | K3s API（Lease/ConfigMap） | 独立 etcd 业务控制面 |
| --- | --- | --- |
| 选主 | `leaderelection` 默认秒级租约，缩短周期会挤压 API Server | 原生 Lease KeepAlive，可独立调优到 1~3 秒 |
| Fencing | `leaseTransitions` 是对象生命周期内的计数；对象删除重建可能归零 | etcd 全局 `Revision` 单调，`Txn` 可原子完成 CAS、Epoch 和路由更新 |
| 路由分发 | ConfigMap 文件挂载依赖 kubelet 同步，延迟通常几十秒 | gRPC `Watch` 毫秒级推送，可从 `Revision` 断点续传 |
| 故障隔离 | API Server、K3s 升级、RBAC 变更直接影响交易控制面 | 业务控制面与容器编排故障域隔离 |
| 热路径 | 不应在订单路径调用 K8s API | 应用持有本地原子快照，热路径零控制面 RPC |
| 数据语义 | 声明式 Kubernetes 对象，不是业务事务存储 | 原生 CAS/Txn、Lease、Watch，适合路由与 Epoch 一致性 |

因此：

- K3s `ConfigMap` 只保存**静态基础设施描述**，例如 Headless Service 名称、命名空间和端口。
- K3s `Lease` **不再用于业务分片选主**。
- etcd 的 `/exchange/v1/` **只保存控制状态**，严禁写入订单、账户余额、WAL 或高频行情。

## 3. 组件职责

| 组件 | 职责 | 明确禁止 |
| --- | --- | --- |
| K3s Scheduler / StatefulSet | 拉起和重建 matching Pod，保持固定 Pod 名与本地卷 | 不决定业务 Leader，不保存交易开关 |
| Headless Service + CoreDNS | 将 `matching-s0-0.matching-hs...` 解析到 Pod IP | 不做业务负载均衡，不感知 Leader |
| K3s ConfigMap | 保存 shard 的静态基础设施元数据 | 不保存 Epoch、Leader、动态路由、交易开关 |
| 独立 etcd 集群 | Lease 选主、Epoch Fencing、权威路由、交易开关、服务注册 | 不承载订单热路径与 WAL 数据 |
| Gateway | 本地快照读取路由与开关，直连匹配 Pod | 正常订单路径不查 K8s API / etcd |
| Matching Core | 通过 etcd 竞选分片 Leader，校验请求 Epoch，执行单写者撮合 | 不由 K3s Lease 直接授予写权限 |
| Persistence / Clearing | 消费成交事件并异步落盘 | 不把业务数据写进 `/exchange/v1/` |

## 4. etcd 数据模型

```text
/exchange/v1/
├── cluster/flags/trading-mode                 # NORMAL | CANCEL_ONLY | HALTED
├── markets/{symbol}/meta                      # symbol -> shard
├── shards/{shardID}/leader                    # election key
├── shards/{shardID}/epoch                     # strictly monotonic fencing epoch
├── shards/{shardID}/route                     # primary ID + direct Pod endpoint + epoch
└── services/{role}/{instanceID}               # lease-backed service discovery
```

### 4.1 选主与 Epoch

1. Matching Core 使用 etcd `concurrency.NewSession` 建立 Lease。
2. 每个 shard 通过 `concurrency.NewElection` 竞争 `/exchange/v1/shards/{shardID}/leader`。
3. 胜选后通过同一个 CAS `Txn` 完成：`/shards/{shardID}/epoch` 原子加一，并写入新的 `/shards/{shardID}/route`。
4. 因此 Watch 观察不到“新 route 配旧 epoch”或“新 epoch 配旧 route”的中间状态。
5. 所有写请求携带 `ExpectedEpoch`；旧主恢复后携带旧 Epoch 的请求会被拒绝。
6. Lease 丢失时立即停止对外写服务。

Epoch 必须来自 etcd 中的持久计数器，而不是进程启动序号或 K8s 对象当前字段，否则删除重建后可能回退。

### 4.2 路由与交易开关

- Gateway 启动时加载 etcd 全量控制快照，然后通过 `Watch` 增量更新本地 `atomic.Pointer`。
- Matching Core 的 etcd 选主事务同时发布 `ReplEndpoint`，Standby 直接根据权威 route 建立 WAL 复制。
- 正常下单只读本地快照，不产生 etcd RPC。
- `trading-mode`、market 映射或 shard route 更新后，所有实例通过 Watch 收敛。
- Watch 断线后必须从最后 `Revision` 续传；发生 compaction 时重新全量加载。
- 路由更新与 Epoch 更新必须在同一 etcd `Txn` 中完成，不允许 Gateway 根据 K8s Lease 快照猜测 Leader。

### 4.3 服务注册

Gateway、marketdata、privatedata 和 trade-consumers 通过 etcd Lease 注册实例，便于控制面提供统一服务发现。K3s 仍负责这些进程的编排和重启，两者职责不冲突。

## 5. K3s 资源职责

### 5.1 StatefulSet + Headless Service

- 撮合分片必须使用 `StatefulSet`，禁止用普通 `Deployment` 承载有状态撮合写者。
- Pod 名称保持稳定，例如 `matching-s0-0`、`matching-s0-1`。
- Headless Service 使用 `clusterIP: None` 和 `publishNotReadyAddresses: true`，使 Standby 能建立复制连接。
- K3s 仅通过 DNS 提供稳定地址；当前业务 Leader 由 etcd route 决定。

### 5.2 ConfigMap

ConfigMap 只保存基础设施描述：

```json
{
  "shards": {
    "shard-0": {
      "shard_id": "shard-0",
      "headless_service": "matching-hs",
      "namespace": "crypto-exchange",
      "rpc_port": 41001,
      "repl_port": 42001,
      "replicas": 2,
      "pod_prefix": "matching-s0"
    }
  }
}
```

不得再向该配置加入 `trading_mode`、`markets`、`lease_name` 或动态 Leader 信息。

### 5.3 RBAC

业务服务不需要 Kubernetes API RBAC。它们只依赖 K3s 注入的 Pod 名称、命名空间、DNS 与本地卷。独立的 etcd 控制面通过 etcd 自身认证/授权配置管理。

## 6. 代码落点

| 路径 | 职责 |
| --- | --- |
| `internal/controlplane/controlplane.go` | 业务控制面接口与不可变快照 |
| `internal/controlplane/etcd/` | Lease 选主、Epoch CAS、RouteCache Watch、服务注册 |
| `internal/controlplane/k8s/` | 仅保存 K3s 基础设施元数据和 CoreDNS 地址解析 |
| `cmd/gateway` | 读取本地控制快照，按 Epoch 直连 matching Pod |
| `cmd/matching-core` | 通过 etcd 竞选 Leader，维护单写者与 Fencing |
| `deploy/k3s/configmap.yaml` | 仅基础设施配置 |
| `deploy/k3s/etcd-bootstrap-job.yaml` | 初始化交易开关与 market 映射；route 由选主事务创建 |
| `deploy/k3s/raft-cluster.yaml` | 独立 3 节点 etcd 集群 |

## 7. 一致性验收

### 7.1 单元与竞态测试

```bash
cd source/backend-final
go test -race ./internal/controlplane/...
go test -race ./internal/distributed/...
```

必须验证：

- etcd Epoch 在 Leader 重选后严格递增；
- 旧 Epoch 写请求返回 `EPOCH_MISMATCH`；
- Watch 更新路由后 Gateway 本地快照原子切换；
- 正常路由读取不产生控制面 RPC；
- K3s 基础设施快照不包含任何业务控制字段。

### 7.2 集成与故障注入

```bash
ETCD_TEST_ENDPOINTS=http://127.0.0.1:23791,http://127.0.0.1:23792,http://127.0.0.1:23793 \
  go test -race ./internal/controlplane/etcd
```

在 staging 上执行：

1. 强杀当前 shard Leader Pod。
2. 等待 etcd Lease 过期并产生新 Leader。
3. 验证新 Epoch 大于旧 Epoch。
4. 让旧 Leader 恢复并发送旧 Epoch 请求，必须被 Fencing 拒绝。
5. 用 Porcupine 校验切主期间下单/撤单历史线性一致。
6. 记录切主耗时、p50/p99/p999、etcd Watch 收敛延迟、CPU、RSS、Go heap 和 GC 暂停。

测试日志统一归档到 `docs/testing/YYYY-MM-DD-control-plane/`。

## 8. 实施顺序

1. 保留 K3s 的 StatefulSet、Headless Service 与 CoreDNS 寻址。
2. 将业务选主、Epoch、路由和开关迁移到独立 etcd。
3. Gateway 与数据服务切换到 etcd 本地快照。
4. 删除 K3s Lease 业务选主代码和 K8s API RBAC 依赖。
5. 在 staging 完成故障注入、Porcupine 与弱网测试。
6. 通过完整集成测试后合并到 `distributed-migration`，最终再进入 `main`。

## 9. 常见误区

- **“K3s 自带 etcd，所以不需要独立 etcd”**：错误。K3s 自带存储属于 Kubernetes 控制面，不能替代业务控制面的独立故障域和事务语义。
- **“ConfigMap 挂载也能做交易开关”**：不可接受。文件同步延迟和跨键非原子性会制造节点间状态窗口。
- **“Lease 能防脑裂”**：Lease 只负责租约；必须由下游 Epoch 校验阻止旧主恢复写。
- **“etcd 可以顺手存订单”**：错误。订单和 WAL 属于数据面，etcd 只保存低频控制状态。
