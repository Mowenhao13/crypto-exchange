# Hertz 网关与 WebSocket 替换架构设计方案

> **状态**：Phase 1/2 实施中（`feat/hertz-gateway`）
> **基线草案**：[hertz-gateway-draft.md](./hertz-gateway-draft.md)
> **关联架构文档**：[K3s 与 etcd 控制面职责划分](../control/k3s_and_etcd.md)、[后端架构分层与缺口分析](../backend-architecture-and-gaps.md)、[行情引擎 V2 设计](../../market_data_engine/engine_design.md)、[私有数据 WebSocket 设计](../../private_data_websocket/design.md)
> **运行环境基准**：`Go 1.26.12`（`linux/amd64`）、K3s + 独立 3 节点 etcd 控制面

---

## 1. 背景与目标

当前仓库的接入层（Gateway）与实时推送层同时存在**分布式入口**和**单体全功能入口**两套代码，底层均依赖 `github.com/labstack/echo/v4`（`v4.9.0`）与 `github.com/gorilla/websocket`（`v1.5.0`）。在向多品种、高并发分布式撮合架构演进的过程中，现有接入层暴露出以下核心瓶颈：

1. **网络与序列化开销高**：标准 `net/http` + `encoding/json` 在高并发下单与行情广播场景下分配率高、GC 压力大；行情 WebSocket 在每个订阅者协程中重复执行 `Wire()` 格式化和 JSON 序列化（$O(N)$ 扇出成本）。
2. **分布式韧性不足**：`cmd/gateway` 缺乏限流、全局在途请求保护、滑动窗口熔断器、切主自动重试和全链路 `traceparent` 透传；下游 `matchingrpc.Client` 使用单连接单把 `sync.Mutex` 串行化所有并发请求，成为网关热路径瓶颈。
3. **WebSocket 慢消费者与缺口风险**：`internal/marketdata/hub.go` 在订阅者缓冲满时仅累加 `dropped` 并静默丢帧，**未执行慢消费者剔除**，导致客户端增量盘口出现不可察觉的序号断层；停机时未向在线连接下发 `CloseGoingAway (1001)`。
4. **双套接入层割裂**：`cmd/marketdata` 与 `cmd/privatedata` 仍为健康检查空壳，单体 `internal/gateway/http` 与分布式 `cmd/gateway` 无法共享统一的鉴权、限流、可观测和 WS 引擎。

**核心设计目标**：

- 使用 **CloudWeGo Hertz** 全面替换 Echo，统一分布式与单体接入层的 HTTP 路由、中间件洋葱管线、序列化（Sonic）和优雅启停生命周期。
- 重构并替换当前直接耦合 `net/http` 与 `gorilla/websocket` 的推送实现，抽离统一的 `internal/gateway/ws` 引擎，落地**单次序列化扇出、分级慢消费者剔除、无锁本地快照、同源区间序列号对齐**与优雅退服。
- 保持对外 REST/WS 契约对现有前端（`source/frontend`）、模拟器（`internal/simulator`）和压测脚本（`deploy/k3s/k6`）平滑兼容，最终从 `go.mod` 彻底移除 `github.com/labstack/echo/v4`。

---

## 2. 当前 Gateway 与 WebSocket 代码全量盘点

### 2.1 Echo HTTP 接入层清单

| 位置 | 角色与监听端口 | 当前依赖 | 现有路由 / 能力 | 现状缺口与迁移要点 |
| :--- | :--- | :--- | :--- | :--- |
| `source/backend-final/cmd/gateway/main.go` | 分布式交易网关（`:13002`，K3s 2 副本） | `echo/v4`、`middleware.Recover`、`matchingrpc.Client`、`cpEtcd`、`risk.ShardedLedger` | `/livez`、`/readyz`、`/routes`、`/infrastructure`、`POST /accounts/:userID/credit`、`GET /accounts/:userID/balance`、`POST /order`、`DELETE /order/:id` | 无鉴权/验签、无限流与 In-Flight 保护、无熔断/切主重试、无 OTel HTTP 中间件、`/readyz` 硬编码 200、`matchingrpc.Client` 单连接锁串行、内置本地内存账本存在跨 Pod 超卖风险 |
| `source/backend-final/cmd/marketdata/main.go` | 分布式公共行情网关（`:13003`，K3s 2 副本） | `echo/v4`、`cpEtcd` | `/livez`、`/readyz`、`/markets` | 仅骨架，尚未接入上游事件流与 `Aggregator`/WS 推送 |
| `source/backend-final/cmd/privatedata/main.go` | 分布式私有回报网关（`:13004`，K3s 2 副本） | `echo/v4`、`cpEtcd` | `/livez`、`/readyz`、`/shards` | 仅骨架，尚未接入上游事件流与 `privatedata.Hub`/WS 推送 |
| `source/backend-final/internal/gateway/http/server.go` | 单体全功能网关（由 `cmd/exchange` 启动，`:3002`） | `echo/v4`、`middleware.CORS`、`otelhttp` | 订单下单/撤单/查单、盘口/最优价/成交查询、`/livez`、`/readyz` | `PlaceOrderRequest.UnmarshalJSON` 含大小写与数字/字符串宽容解析逻辑，迁移 Sonic 时必须保持兼容 |
| `source/backend-final/internal/gateway/http/auth.go` | 单体认证与 API Key | `echo/v4`、`internal/auth` | `/auth/login`、`/api-keys` CRUD、`authorized`/`sessionAuthorized` 包装器 | 仅支持静态 Bearer JWT 与 `X-API-Key`（`id.secret`），缺少 HMAC-SHA256 签名防重放与本地缓存 |
| `source/backend-final/internal/gateway/http/user_account.go` | 用户与账户接口 | `echo/v4` | `POST /users`、`GET /users/:userID`、`GET /users/:userID/accounts`、兼容存款 | 路由/状态码契约需 100% 保留给前端 |
| `source/backend-final/internal/gateway/http/funding.go` | 充提状态机接口 | `echo/v4` | `/users/:userID/deposits`、`/withdrawals`、`/funding`、`Idempotency-Key` | 需保留 `Idempotency-Key` 校验与错误映射；列表接口后续补游标分页 |
| `source/backend-final/internal/gateway/http/market_data.go` | 行情 HTTP/WS 胶水层 | `echo/v4`、`internal/marketdata` | `GET /market/:market/snapshot`、`GET /ws/market/:market` | 直接传递 `c.Response()` / `c.Request()` |
| `source/backend-final/internal/gateway/http/private_data.go` | 私有 WS 胶水层 | `echo/v4`、`internal/privatedata` | `GET /ws/private`（支持 `?access_token=` / Header + `topics` 鉴权） | 直接传递 `c.Response()` / `c.Request()` |
| `source/backend-final/internal/gateway/http/*_test.go`（7 个测试文件） | 网关单测与集成测试 | `echo/v4`、`httptest`、`gorilla/websocket` | 覆盖鉴权、下单、账户、充提、持久化、行情/私有 WS | 测试辅助函数（`user_account_test.go:169` 的 `performRequest*`）需切换为 Hertz 测试引擎 |

### 2.2 WebSocket 推送层清单

| 位置 | 当前实现方式 | 已具备能力 | 发现的核心缺陷 |
| :--- | :--- | :--- | :--- |
| `source/backend-final/internal/marketdata/websocket.go` & `hub.go` & `aggregator.go` | `gorilla/websocket.Upgrader` + 每连接 `readPump`/`writePump` + `writeMu` | 先订阅再快照防漏帧、Ping/Pong 心跳、Origin 校验、Treap+Map 价格索引 | 1. **`hub.go:54` 慢消费者不剔除**，仅 `dropped++` 静默丢帧，客户端增量盘口必然错位；<br>2. **`websocket.go:131` 每连接独立 `WriteJSON(message.Wire())`**，广播 $N$ 个客户端重复序列化 $N$ 次；<br>3. **`aggregator.go:326` 潜伏缺陷**：同订单同价位改量时 `DepthDelta.Quantity` 误填了单笔 `order.Size` 而非档位总量 `s.levelQuantityLocked(...)`；<br>4. REST 快照每次 `RLock` 实时构造与编码，无 `atomic.Pointer` 无锁快照；<br>5. 仅有单点 `sequence`，缺少合并区间 `U`/`u`/`pu` 与停机 `CloseGoingAway`。 |
| `source/backend-final/internal/privatedata/websocket.go` & `hub.go` | `gorilla/websocket.Upgrader` + 每连接 `readPump`/`writePump` + `writeMu` | 用户级单调 `sequence`、`ready` 边界帧、Topic 过滤、**已实现慢消费者剔除**（`removeSubscriptionLocked`） | 1. 强耦合 `net/http.ResponseWriter` 与 `gorilla/websocket`；<br>2. 默认缓冲偏小（`DefaultSubscriptionBuffer = 64`，草案建议私有回报提升至 1024 并带告警）；<br>3. 缺少停机 `CloseGoingAway` 广播与 Prometheus 连接/剔除指标；<br>4. 同用户多端连接时重复 JSON 序列化。 |

### 2.3 外部调用方契约约束

- **前端**（`source/frontend/lib/api.js`）：访问 `/auth/login`、`/users`、`/users/:id`、`/users/:id/accounts`、`/book/:market`、`/trades/:market`、`/order`、`/order/:userID`，强校验字段名如 `accessToken`、`Asks`、`Bids`、`OrderID`。
- **模拟器**（`source/backend-final/internal/simulator/client.go`）：访问 `/order`、`/order/:userID`、`/book/ETH/ask`、`/book/ETH/bid`、`/order/:id?userID=...`。
- **K3s 压测脚本**（`deploy/k3s/k6/load-test.js`）：访问 `:13002` 的 `POST /order` 和 `DELETE /order/:id?market=...`（注意当前 `cmd/gateway/main.go` 要求字段 `symbol`/`price_ticks`/`qty_lots` 与查询参数 `symbol`，与 `load-test.js` 的 `market`/`price`/`size` 存在契约偏差，本次迁移将在新 Gateway DTO 层统一规范并兼容）。

---

## 3. 草案与本项目现状的关键架构对齐决策

基线草案（[hertz-gateway-draft.md](./hertz-gateway-draft.md)）给出了通用的 Hertz 网关理想模型。结合本仓库真实技术栈与最新上游生态核查，正式方案作出以下 **4 项关键对齐决策**：

### 决策 1：WebSocket 选型 —— 放弃已归档的 `hertz-contrib/websocket`，采用统一 `ws` 抽象 + Hertz 官方 `adaptor`

> **生态核查结论**：CloudWeGo 官方已将 `github.com/hertz-contrib/websocket` 标记为 **Deprecated / Archived**。其私有 Hijack 分支在高频断连/异步写下容易与 Hertz 连接池冲突（需关闭 `NoHijackConnPool`），且不再提供安全与新版 Go 维护。官方推荐路线是使用 `github.com/cloudwego/hertz/pkg/common/adaptor` 对接标准 WebSocket 库。

因此本方案明确采用**“业务协议与底层传输解耦 + 网络库按角色分治”**：

| 维度 | 方案 A（推荐默认）：`internal/gateway/ws` + Hertz `adaptor` + `gorilla/websocket`（或 `coder/websocket`） | 方案 B（不推荐）：`hertz-contrib/websocket` | 方案 C（万级并发远期演进）：事件驱动 `gws` / `gobwas/ws` |
| :--- | :--- | :--- | :--- |
| 维护状态与 Go 1.26 兼容 | 上游活跃，官方推荐路径，无归档依赖风险 | 已归档停更，风险高 | 社区活跃，适合单机 5w~10w+ 连接 |
| 代码迁移成本 | 低：现有测试与握手语义完全兼容，核心改造聚焦于 Hub/队列/序列化/慢消费剔除 | 中：需改写 Upgrader 且受限于 `NoHijackConnPool` | 高：需重写读写回调模型与事件循环 |
| 网络库分治策略 | **`cmd/gateway`（纯 REST）默认用 Netpoll**；**`cmd/marketdata` / `cmd/privatedata` / `cmd/exchange`（含 WS）在 Phase 0 实测 `netpoll + adaptor Hijack`**，如存在生命周期或关闭竞态隐患则显式切换 `server.WithTransport(standard.NewTransporter)` | 必须关闭 `NoHijackConnPool`，与 `standard` 传输器存在历史超时坑 | 独立 epoll 监听，与 Hertz REST 物理隔离 |

**架构收益**：将 WebSocket 升级、读写泵、心跳、写超时、有界发送通道、慢消费者剔除和优雅关机全部收口到 **`internal/gateway/ws`**，让 `internal/marketdata` 和 `internal/privatedata` **彻底移除对 `net/http` 和具体 WS 库的直接依赖**；未来若单机 WS 突破 10w 连接，可无痛替换 `internal/gateway/ws` 底层驱动为 `gws` 而业务零感知。

### 决策 2：路由桥接层 —— 将草案 `RaftRouter + Kitex` 对齐为 `ShardRouter`（可插拔 Backend 接口）

- **现状事实**：根据 [K3s 与 etcd 控制面职责划分](../control/k3s_and_etcd.md)，当前 3 节点 Raft 集群运行的是**独立 etcd 业务控制面**（`deploy/k3s/control-etcd.yaml`），负责分片选主、单调 `Epoch` 和权威 `ShardLeader`；撮合数据面为分片 `matching-core`（Primary/Standby），通过 `internal/matchingrpc` 通信。
- **对齐方案**：
  - 定义统一的 `MatchingBackend` 接口与 `ShardRouter` 调度层，取代 `cmd/gateway/main.go` 中简陋的 `shardClientPool`。
  - **近期落地**：`ShardRouter` 从 `controlplane.ControlPlane` 本地 `atomic.Pointer` 快照 O(1) 读取目标分片 `Endpoint` 与 `Epoch`（热路径零 etcd RPC），底层把 `matchingrpc.Client` 改造为**连接池 / `RequestID` 多路复用 + 滑动窗口熔断器 + 切主/Epoch 错配短超时重试**，并透传 W3C `traceparent`。
  - **远期兼容**：如果后续撮合分片演进为内嵌 Raft 3 节点共识或切换为 **Kitex Thrift/Protobuf RPC**，只需新增 `KitexMatchingClient` 实现 `MatchingBackend` 接口并注入 `ShardRouter`，Hertz 中间件、Handler 和限流风控层零改动。

### 决策 3：JSON 序列化 —— Go 1.26 下启用 Sonic 并守住宽容反序列化契约

- Hertz `v0.10.x` 在 `linux/amd64` 上默认启用 `bytedance/sonic`（需锁定 **`sonic >= v1.15.0`** 以完整支持本机 `Go 1.26.12`），同时保留 `-tags stdjson` 或 `render.ResetJSONMarshal(json.Marshal)` 一键回退能力。
- 针对单体 `PlaceOrderRequest.UnmarshalJSON` 的宽容解析（兼容大小写字段名、下划线及数字/字符串形式十进制），在 Phase 0 必须通过全量单测验证 Sonic 走标准 `json.Unmarshaler` 接口的行为与 `encoding/json` 100% 等价。

### 决策 4：严守网关无状态边界 —— 剥离本地内存风控账本的耦合

- 草案强调网关必须彻底无状态，而当前 `cmd/gateway/main.go:119` 在每个 Gateway Pod 内存里创建了 `risk.NewShardedLedger(16)`（多副本并发下单会导致跨 Pod 双花/超卖）。
- 本方案将 Hertz 网关收口为**纯无状态静态风控校验**（交易开关、交易对存在性、`tickSize`/`lotSize` 步长校验、必填 `client_order_id` 格式校验）。预冻结能力抽象为 `PreTradeRiskClient` 接口：开发/单副本调试模式下可注入现有内存实现作为过渡，生产分布式路径对接独立按 `UserID` 分片的有状态风控账本服务，避免本次网关框架迁移与风控服务拆分相互阻塞。

---

## 4. 目标架构全景与包结构规划

### 4.1 分布式与单体统一的网关分层拓扑

```mermaid
flowchart LR
    Client["REST / WebSocket Clients"] --> LB["Ingress / LB (TLS Termination)"]

    subgraph Edge["Hertz 接入与推送层（彻底无状态）"]
        GW["cmd/gateway (:13002)\nHertz + Netpoll\n洋葱中间件 + ShardRouter"]
        MD["cmd/marketdata (:13003)\nHertz + internal/gateway/ws\n无锁快照 + 预序列化广播"]
        PD["cmd/privatedata (:13004)\nHertz + internal/gateway/ws\n按 UID 隔离推送"]
    end

    LB --> GW
    LB --> MD
    LB --> PD

    subgraph CP["控制面（热路径零 RPC）"]
        ETCD["3-Node etcd Raft Cluster\n/exchange/v1/*"]
        K3S["K3s Infra ConfigMap\nCoreDNS"]
    end

    ETCD -. "Watch -> atomic.Pointer" .-> GW
    ETCD -. "Watch -> atomic.Pointer" .-> MD
    ETCD -. "Watch -> atomic.Pointer" .-> PD
    K3S -. "FileWatcher" .-> GW

    subgraph Core["撮合与事件数据面"]
        MC0["matching-core shard-0\nPrimary / Standby (Epoch Fencing)"]
        MC1["matching-core shard-N\nPrimary / Standby (Epoch Fencing)"]
        STREAM["撮合事件流\nReplication / Kafka / EventStream"]
    end

    GW -- "matchingrpc (Pool/Mux + CB + Retry + traceparent)" --> MC0
    GW -- "matchingrpc (Pool/Mux + CB + Retry + traceparent)" --> MC1
    MC0 --> STREAM
    MC1 --> STREAM
    STREAM --> MD
    STREAM --> PD
```

> 单体模式（`cmd/exchange`，`:3002`）直接复用同一套 `internal/gateway/middleware`、`internal/gateway/ws` 与 Hertz Server 封装，将撮合调用指向本地 `sequencer`，行情与私有推送指向本地 `marketdata.Aggregator` 与 `privatedata.Hub`，避免维护两套 HTTP/WS 框架代码。

### 4.2 代码目录与模块划分

```text
source/backend-final/internal/gateway/
├── server/                 # Hertz Server 构建器、Sonic 配置、OnRun/OnShutdown、探针 (/livez, /healthz, /readyz)
│   ├── server.go
│   └── probes.go
├── middleware/             # 共享洋葱中间件管线（分布式与单体复用）
│   ├── recovery.go         # Panic Recovery + trace_id 结构化日志
│   ├── metrics.go          # 对接 internal/observability（Prometheus/OTel 延迟直方图、QPS、状态码）
│   ├── tracing.go          # W3C traceparent 提取/注入（替换 otelhttp）
│   ├── cors.go             # CORS 配置（hertz-contrib/cors 或轻量原生中间件）
│   ├── trading_mode.go     # 本地 atomic.Pointer 交易开关门控 (NORMAL / CANCEL_ONLY / HALTED)
│   ├── inflight.go         # 全局最大在途请求数限制（原子信号量，快速返回 429）
│   ├── auth.go             # 统一认证：Bearer JWT / Legacy X-API-Key / HMAC-SHA256 防重放 + 本地 Secret 缓存
│   └── ratelimit.go        # 按 UID 分片本地令牌桶限流（区分普通用户 / 做市商配额 + 定期淘汰）
├── router/                 # 分布式撮合路由桥接层（ShardRouter）
│   ├── shard_router.go     # 对接 controlplane.ControlPlane，切主/Epoch 重试与短超时预算分配
│   ├── circuit_breaker.go  # 滑动窗口三态熔断器（Closed / Open / Half-Open），按 shard/endpoint 隔离
│   └── backend.go          # MatchingBackend 接口（默认 matchingrpc 连接池/多路复用；预留 Kitex 实现）
├── ws/                     # 统一 WebSocket 传输与连接治理引擎（屏蔽底层 WS 库）
│   ├── upgrader.go         # 基于 Hertz adaptor 的握手与 Origin 校验
│   ├── conn.go             # 单连接状态、有界 chan []byte、独立 writeLoop、SetWriteDeadline、Ping/Pong
│   ├── registry.go         # 全局在线连接注册表、优雅停机 CloseGoingAway (1001) 广播
│   ├── policy.go           # 三级背压策略：HardEvict（增量盘口）/ Conflate（快照 Ticker）/ HighWaterEvict（私有回报）
│   └── metrics.go          # 在线连接数、广播字节、慢消费剔除数、写超时数指标
├── distributed/            # 分布式 cmd/gateway 的 Hertz Handler（下单/撤单/路由/风控适配）
│   ├── handler.go
│   ├── dto.go              # 统一 DTO（兼容 v1 规范与 k6 压测格式）与静态风控校验
│   └── risk_adapter.go     # PreTradeRiskClient 接口（解耦本地内存账本）
└── http/                   # 单体 cmd/exchange 业务 Handler（由 echo.Context 迁移至 Hertz *app.RequestContext）
    ├── server.go / auth.go / user_account.go / funding.go / market_data.go / private_data.go
    └── *_test.go           # 迁移至 Hertz ut.PerformRequest 与实端口 WS 测试
```

---

## 5. 中间件管线设计：热路径洋葱模型

Hertz 中间件严格按**“开销最小、拦截率最高、越靠外越兜底”**的顺序注册，确保非法或超载流量在进入反序列化和下游 RPC 之前被拦截：

| 顺序 | 中间件 | 核心逻辑与数据结构 | 拦截响应与指标 | 适用范围 |
| :---: | :--- | :--- | :--- | :--- |
| 1 | **Panic Recovery** | 捕获 Handler/下游 panic，输出含 `trace_id`、`route`、`stack` 的 JSON 日志 | `500` + `gateway_panics_total` | 全局 |
| 2 | **Metrics & Access Log** | 记录开始时间，退出时按路由模板（非原始 URL，避免高基数）写入 `internal/observability` | `gateway_http_requests_total`、`gateway_http_request_duration_seconds`（Histogram） | 全局（探针降采样日志） |
| 3 | **OTel Tracing** | 使用全局 `otel.GetTextMapPropagator()` 提取 W3C `traceparent` 创建 Server Span，写入 `ctx`；通过 `logrus.Hook` 关联 `trace_id`/`span_id` | 透传至 `matchingrpc.Request.TraceParent`（头部 1% 采样 + 错误/慢请求尾部保留） | 业务路由（跳过 `/livez`） |
| 4 | **CORS** | 校验允许 Origin 与 Header（保留 `Authorization`、`X-API-Key`、`Idempotency-Key`，新增 `X-TIMESTAMP`、`X-SIGNATURE`） | `204` 预检 | 浏览器/公开 API |
| 5 | **TradingMode Gate** | 无锁读 `control.TradingMode()`：`HALTED` 拦截所有写接口；`CANCEL_ONLY` 放行 `DELETE /order/:id`，拦截 `POST /order` | `503`（Halted）/ `409`（Cancel-Only） | 写路径 |
| 6 | **Global In-Flight Limit** | `atomic.Int64` 原子计数，超过 `GATEWAY_MAX_INFLIGHT`（如 4096）立即拒绝；防止选主或下游抖动期间协程暴涨 | `429` + `gateway_rejected_inflight_total` | 写路径 / 重查询路径 |
| 7 | **Auth & Anti-Replay** | 统一鉴权三模式：<br>① **HMAC-SHA256（推荐机器高频交易）**：提取 `X-API-KEY`、`X-TIMESTAMP`（校验 $|\Delta t| \le 5\text{s}$ 防重放）、`X-SIGNATURE`，从**网关本地分片内存缓存**（TTL + 吊销 Watch/失效通知，热路径零 DB 查询）取 Secret 计算比对；<br>② **Bearer JWT Session**（前端/WebSocket 兼容）；<br>③ **Legacy `X-API-Key`**（向后兼容现有测试与模拟器）。 | `401` / `403` + `gateway_auth_failures_total{reason}` | 私有与写路由（行情/探针跳过） |
| 8 | **Per-UID Rate Limit** | 鉴权产出 `Principal{UserID, Tier}` 后，按 `UserID` 访问 64 分片本地令牌桶（`golang.org/x/time/rate`）；区分普通用户（如 20 req/s, burst 40）与做市商（如 500 req/s, burst 1000）；后台定期淘汰 10m 闲置桶防内存泄漏 | `429` + `Retry-After` + `gateway_ratelimit_rejected_total` | 鉴权后的写/查路由 |
| 9 | **Handler & Static Risk** | Sonic 解析 Body，静态校验：`symbol` 存在、`price`/`qty` 正整数且对齐 `tickSize`/`lotSize`（来自控制面 `Market` 元数据）、`client_order_id` 长度与字符合法性 | `400` + `gateway_validation_errors_total` | 各业务 Handler |

> **关键约束**：探针路由 `/livez`、`/healthz`、`/readyz` 与静态行情只读路由 `/api/v1/depth`、`/market/:market/snapshot` 不经过鉴权、全局写限流与 `TradingMode` 写门控，保证极端行情或停盘期间运维探针与只读盘口持续可用。

---

## 6. 核心桥接层设计：`ShardRouter` 与 `matchingrpc` 演进

### 6.1 `matchingrpc.Client` 并发瓶颈改造

当前 `source/backend-final/internal/matchingrpc/client.go:59` 使用单连接 + 单把 `sync.Mutex` 包裹 `writeFrame` 和 `readFrame`，在高并发下把网关所有请求串行化成单队列。迁移方案提供两步平滑升级：

1. **连接池化 + `RequestID` 多路复用（二选一，推荐连接池起步、按需升级多路复用）**：
   - **默认实现（固定连接池，每分片 8~16 条 TCP 长连接）**：实现简单、无单连接队头阻塞（TCP 丢包只影响 1/16 流量）、天然与现有 `matchingrpc.Server` 协议兼容（服务端每连接已起独立读协程，无需改服务端线协议即可立刻释放 16x 并发度）。
   - **后续增强（全双工多路复用）**：每连接独立读协程按 `Response.RequestID` 路由回 `pending map[uint64]chan Response`，进一步减少连接数。
2. **协议扩展（向后兼容 JSON 字段）**：
   - 在 `matchingrpc.Request` 新增 ``TraceParent string `json:"traceparent,omitempty"` ``，由 `ShardRouter` 从 `ctx` 注入，在 `matching-core` 还原 OTel Span，彻底打通跨进程链路追踪。
   - 在 `matchingrpc.Response` 新增 ``LeaderHint string `json:"leader_hint,omitempty"` ``（可选），配合已有 `CurrentEpoch`，在控制面 Watch 尚未送达的毫秒级窗口内提供快速重定向线索。

### 6.2 `ShardRouter` 切主重试与滑动窗口熔断器

```mermaid
sequenceDiagram
    autonumber
    participant H as Hertz Handler
    participant SR as ShardRouter
    participant CP as ControlPlane (Local atomic.Pointer)
    participant CB as CircuitBreaker (per shard)
    participant MC as matching-core Primary

    H->>SR: PlaceOrder(ctx[1.5s], req[client_order_id])
    loop attempt = 0..2 (受外层 ctx 严格约束)
        SR->>CP: LookupMarketRoute(symbol) [零 RPC]
        CP-->>SR: ShardLeader{ShardID, Endpoint, Epoch, State}
        SR->>CB: Allow(shardID, endpoint)
        alt 熔断器 Open
            CB-->>SR: ErrCircuitOpen (快速失败)
            SR-->>H: 503 Service Unavailable
        else 熔断器 Closed / Half-Open
            SR->>MC: Send(subCtx[400ms], req + ExpectedEpoch + traceparent)
            alt OK
                MC-->>SR: StatusOK (OrderID, Fills, Seq)
                SR->>CB: RecordSuccess()
                SR-->>H: 200 OK
            else StatusNotLeader / StatusEpochMismatch
                MC-->>SR: CurrentEpoch / LeaderHint
                Note over SR: 等待 30~50ms 刷新 etcd Watch 快照；若 Epoch 未更新则用 LeaderHint 或跳过旧节点
            else 网络错误 / 单次子超时
                SR->>CB: RecordFailure()
                Note over SR: 仅对带 client_order_id 的幂等请求重试
            end
        end
    end
```

**关键工程护栏（线性一致性与防雪崩）**：

1. **重试幂等约束**：
   - 仅当 `req.ClientOrderID != ""`（或为 `CANCEL_ORDER` / 只读查询）时允许在网络不确定错误（超时/断连）后自动重试，防止无幂等键订单被重复撮合；
   - `StatusNotLeader` / `StatusEpochMismatch` 属于**明确未执行**，可直接重定向重试。
2. **预算隔离**：外层下单请求总超时（默认 `1500ms`），单次下游 RPC 子超时（默认 `400ms`），重试退避 `30ms -> 60ms`（带抖动），确保 3 次尝试（覆盖一次切主 + 一次新主探测）绝不突破总延迟 SLA。
3. **三态熔断器**：每个 `shardID` 独立维护 10 秒滑动窗口（10 个 1 秒桶）；窗口内请求数 $\ge 20$ 且失败率（仅计网络超时/5xx/连接断开，**不计业务拒绝如余额不足**）$> 50\%$ 时切入 `Open`（默认冷却 `3s`），之后进入 `Half-Open` 放行 3 个探测请求验证恢复。
4. **Epoch 防脑裂闭环**：每次重试必须重新从 `control.LookupMarketRoute(symbol)` 读取最新 `Epoch` 填入 `ExpectedEpoch`，绝不沿用第一次尝试的旧 `Epoch` 去打新主；若返回 `StatusEpochMismatch` 且本地快照落后于 `resp.CurrentEpoch`，触发一次异步快照校正。

---

## 7. WebSocket 替换、无锁行情快照与无损对齐设计

### 7.1 统一 `internal/gateway/ws` 引擎设计

替代 `internal/marketdata/websocket.go` 和 `internal/privatedata/websocket.go` 中重复且耦合 `net/http` 的实现，建立统一的连接模型：

```go
type EvictPolicy uint8

const (
    PolicyHardEvict      EvictPolicy = iota // 增量盘口：队满立即踢断，客户端重连对齐快照
    PolicyConflateLatest                    // Ticker/全量快照：队满丢弃旧帧，覆盖为最新一帧
    PolicyHighWaterEvict                    // 私有回报：大缓冲(1024)+高水位告警，真满时踢断
)

type Client struct {
    id          uint64
    conn        Conn              // 封装底层 websocket.Conn（gorilla/coder 可替换）
    send        chan []byte       // 有界发送通道：承载已预序列化的不可变 JSON 帧
    policy      EvictPolicy
    writeWait   time.Duration     // 默认 2s，防底层 TCP 窗口为 0 卡死写协程
    closed      atomic.Bool
    onEvict     func(reason string)
}
```

**核心改造点**：

1. **Broadcast-Once 单次序列化**：
   - 广播前由发布侧使用 Sonic 将 `WireMessage` 一次性编码为不可变 `[]byte`（只读共享，禁止发送后修改），再向所有匹配订阅者的 `chan []byte` 扇出指针。
   - 10,000 个行情订阅者场景下，每条撮合事件的 JSON 编码次数从 **10,000 次降至 1 次**，CPU 与堆分配下降 2 个数量级。
2. **消除 `writeMu` 锁争用（单写协程原则）**：
   - 废除现有 `marketdata/websocket.go` 和 `privatedata/websocket.go` 中 `readPump` 与 `writePump` 共抢 `writeMu` 的设计；
   - `readPump` 收到客户端 Ping 时通过无阻塞控制通道或原生 `WriteControl` 规则交由独立 `writeLoop` 串行发送（`writeLoop` 同时消费 `send`、定时 `PingTicker` 和优雅停机 `closeSignal`），彻底杜绝读写协程互相阻塞。
3. **分级慢消费者剔除**：
   - **增量盘口（`marketdata` delta）**：`send` 容量默认 `256`（可配），采用 `PolicyHardEvict` —— `select { case c.send <- payload: default: evictAsync(c, "slow_consumer") }`，立刻移出订阅表、异步关闭连接并上报 `gateway_ws_evictions_total{stream="marketdata",reason="slow_consumer"}`，**彻底根治当前 `marketdata/hub.go:54` 静默丢帧问题**。
   - **Ticker / 快照频道**：采用 `PolicyConflateLatest`（带单槽/小槽最新覆盖），网络抖动时不误杀连接。
   - **私有回报（`privatedata`）**：`send` 容量提升至 `1024`，采用 `PolicyHighWaterEvict` —— 达到 75% 水位记录告警日志与指标，100% 满时踢断保护网关内存，客户端重连后通过 REST 补齐挂单/成交/余额状态。
4. **全局连接注册表与优雅停机 `CloseGoingAway`**：
   - `ws.Registry` 按分片保存本机所有在线 `*ws.Client`；
   - 网关收到 `SIGTERM` 进入 `OnShutdown` 时，向所有在线连接发出 `CloseGoingAway (1001, "server shutting down")` 控制帧并等待短暂刷新窗口（如 500ms）后关闭 Socket，引导客户端立刻平滑切到其他健康 Gateway/Marketdata Pod，避免出现大量半开死连接。

### 7.2 读路径旁路：无锁本地盘口快照（`atomic.Pointer`）

针对 `GET /api/v1/depth` 与兼容路由 `GET /market/:market/snapshot`：

- `marketdata.Aggregator` 的单线程市场投影协程在更新 Treap 盘口后，按预设常用档位（如 `defaultDepth=20`、`maxDepth=100`）或按固定节流周期（如每 50ms / 每次变更）生成不可变只读 `PublishedSnapshot`，包含：
  - 结构化 `WireSnapshot`
  - 预序列化好的 JSON 字节切片 `JSONBytes []byte`（默认档位）
  - 严格同源的 `LastUpdateID uint64`
- 通过 `atomic.Pointer[PublishedSnapshot]` 原子发布。
- Hertz Handler 处理 `GET /api/v1/depth?symbol=BTC-USDT&limit=20` 时直接 `ptr := snap.Load()`，命中默认档位时**零锁竞争、零结构体拷贝、零 JSON 序列化、零 Raft/etcd 访问**，直接 `c.Data(200, "application/json", ptr.JSONBytes)` 返回！

### 7.3 盘口协议修复与无损对齐契约（兼容升级）

为支持草案附录中的**客户端 5 步无损断线重连对齐算法**，同时不破坏现有 `marketdata` 客户端与测试：

1. **修复现有盘口增量 Bug（强制前置修复）**：
   - 修复 `source/backend-final/internal/marketdata/aggregator.go:323-328`：同订单同价格修改数量时，`DepthDelta.Quantity` 必须返回该价位**聚合后的绝对总量** `s.levelQuantityLocked(newSide, order.Price)`，而非单笔订单的 `order.Size`。这保证了任意重叠帧重放时的**天然幂等性**。
2. **向后兼容的区间序列号扩展**：
   - 在 `WireSnapshot` 中保留 `sequence`，并新增同源字段 `last_update_id`（值严格等于 `sequence`）；
   - 在 `WireMessage`（`type == "delta"`）中保留 `sequence`，并新增：
     - `first_update_id`（对应协议 `U`）
     - `final_update_id`（对应协议 `u`）
     - `prev_final_id`（对应协议 `pu`）
   - **同源约束**：无论是单事件直推（`U = u = seq, pu = prevSeq`）还是可选的 50ms/100ms 合并推送窗口（`U = batchFirstSeq, u = batchLastSeq, pu = lastPushedU`），REST 快照的 `last_update_id` 与 WS 增量帧的 `U`/`u`/`pu` **必须由同一条市场投影单写者按同一单调序列号源更新与发布**，严禁走两条独立异步拷贝链路。
3. **客户端对齐语义契约**：
   - 保留现有 `GET /ws/market/:market` 建连即推 `snapshot` 的便捷模式（兼容旧测试）；
   - 新增标准生产对齐频道 `GET /ws/v1/depth?symbol=BTC-USDT`（仅推增量 `depthUpdate` + `U/u/pu`），配合 `GET /api/v1/depth?symbol=BTC-USDT`，严格支持客户端执行“先连 WS 缓冲 → 拉 REST 快照 → 校验 `last_update_id + 1 >= U` → 丢旧帧并按 $U \le \text{last\_update\_id} + 1 \le u$ 对齐 → 实时校验 `pu == localSeq`”的 5 步无损恢复状态机。

### 7.4 分布式 `cmd/marketdata` 与 `cmd/privatedata` 补全

当前 `cmd/marketdata/main.go` 和 `cmd/privatedata/main.go` 仅是 Echo 健康检查空壳。本次迁移一并规划其数据面接入：

- **`cmd/marketdata`（Hertz + `internal/gateway/ws`）**：
  - 后台按 `control.Snapshot().Shards` 动态维护事件消费协程（近期对接 `matching-core` 的 `replication`/事件流或 Kafka `market-events` Topic），驱动本地 `marketdata.Aggregator` 投影；
  - 对外暴露 `GET /api/v1/depth`、`GET /market/:market/snapshot`、`GET /ws/market/:market`、`GET /ws/v1/depth`；
  - 多副本独立消费、各自维护无锁快照，天然水平扩展，无需跨 Pod 转发。
- **`cmd/privatedata`（Hertz + `internal/gateway/ws`）**：
  - 后台消费按 `user_id`（或 `symbol`）分区的私有事件流（Kafka 成交/清算回报 + 撮合订单状态流），投递到本地 `privatedata.Hub`；
  - 对外暴露 `GET /ws/private`（支持短期 WS Ticket 优先、兼容现有 Bearer JWT / `X-API-Key` / `?access_token=` 过渡方案）；
  - 多副本广播扇出：近期每副本消费全量私有事件并在本地 `Hub` 按在线用户过滤（无状态扩容最简），用户规模扩大后可在 Ingress/LB 侧按 `user_id` 做一致性哈希粘性路由 + Kafka 消费组分区绑定。

---

## 8. Hertz 生命周期钩子、健康探针与生产级配置

### 8.1 关键 Server 配置（Linux/AMD64 生产默认）

```go
h := server.New(
    server.WithHostPorts(cfg.HTTPAddr),
    server.WithExitWaitTime(5*time.Second),          // 优雅停机等待在途请求完成
    server.WithReadTimeout(5*time.Second),           // 防止慢速 Slowloris 请求占满连接
    server.WithWriteTimeout(5*time.Second),
    server.WithIdleTimeout(60*time.Second),
    server.WithMaxRequestBodySize(1<<20),            // 限制单次请求体上限 1 MiB
    server.WithHandleMethodNotAllowed(true),
    // REST 节点(cmd/gateway)默认走 Netpoll；
    // WS 节点按 Phase 0 实测结果决定保留 Netpoll 或切 server.WithTransport(standard.NewTransporter)
)
```

> **注意**：使用 `server.New(...)` 而非 `server.Default(...)`，避免挂载 Hertz 默认的明文 Recovery/Logger，改为显式注册统一的 JSON 结构化 Recovery、Metrics 与 Tracing 中间件。

### 8.2 生命周期钩子编排

1. **启动预热（`h.OnRun`）**：
   - 等待 `controlplane.ControlPlane` 初始全量快照加载完成（`Revision > 0`）并启动 Watch；
   - 预建各活跃分片 `matchingrpc` 连接池并做首轮连接探活；
   - 行情服务加载初始快照并拉起事件流消费协程；
   - 向 etcd 注册本实例 Service Lease（确保只有在真正就绪后才暴露服务发现）。
2. **探针语义（替换当前硬编码 200）**：
   - `GET /livez`（保留别名 `GET /healthz`）：只要进程事件循环存活即返回 `200 ok\n`。
   - `GET /readyz`：必须同时满足以下条件才返回 `200 ready\n`，否则返回 `503`：
     - 进程未进入停机排空状态（`!draining.Load()`）；
     - 控制面连接健康且本地路由快照有效（`cmd/gateway`）；
     - 至少存在 1 个活跃分片且未全部处于熔断 `Open` 状态（`cmd/gateway`），或行情事件流处于已连接且延迟未超阈值（`cmd/marketdata`），或单体 `ex.Ready() == nil`（`cmd/exchange`）。
   - 同时把同一套检查函数注册给 `telemetry.SetChecks(liveness, readiness)`，让 Prometheus `crypto_exchange_ready` 指标与 HTTP `/readyz` 严格一致。
3. **优雅停机（`h.OnShutdown`）**：
   - 收到 `SIGTERM` / `SIGINT` 后按严格时序执行：
     1. 置 `draining.Store(true)`，`/readyz` 立即返回 `503`；
     2. 立即向 etcd 注销 Service Lease，通知控制面摘流；
     3. Hertz 停止 accept 新连接，并在 `ExitWaitTime`（`5s`）内等待在途下单 RPC 返回；
     4. 触发 `wsRegistry.Shutdown(500*time.Millisecond)`：向本机所有 WS 客户端发送 `CloseGoingAway (1001)` 帧后关闭连接；
     5. 按依赖逆序释放：后台事件流消费协程 → `ShardRouter` 连接池 → `ControlPlane` Watch → `observability.Provider` 刷出最后一批 Trace/Metrics。
4. **K3s 部署配套（`deploy/k3s/gateway-and-services.yaml`）**：
   - 为 `gateway`、`marketdata`、`privatedata` 补齐 `livenessProbe`（`/livez`）、`readinessProbe`（`/readyz`）、`terminationGracePeriodSeconds: 15` 及 `lifecycle.preStop`（`sleep 3`，给 kube-proxy/Endpoints 摘流留出传播窗口，实现滚动发布零丢单）。

---

## 9. 分阶段迁移路线与回滚策略

遵循 `AGENTS.md` 开发规范：所有代码改动在 `~/projects/crypto-exchange-worktrees/` 下新建独立工作树与功能分支（如 `feat/hertz-gateway`）推进，分阶段合入 `staging` 跑全链路压测与集成验证，达标后再合并回主干。

| 阶段 | 目标与改动范围 | 核心交付与验收门禁 | 回滚方式 |
| :--- | :--- | :--- | :--- |
| **Phase 0：依赖与兼容 PoC** | 在 `feat/hertz-gateway` 引入 `cloudwego/hertz v0.10.x`、`bytedance/sonic >= v1.15.0`；验证 Go `1.26.12` 编译、Sonic 对 `PlaceOrderRequest.UnmarshalJSON` 兼容性，以及 `netpoll` vs `standard` 下 `adaptor` + `gorilla/websocket` 1k 并发反复建连/断连竞态表现 | 输出 Phase 0 验证报告与最终 WS 传输器选型结论（决定 WS 节点是否用 `standard.NewTransporter`）；`go test -race` 零竞态 | 仅 PoC 分支验证，无线上影响 |
| **Phase 1：公共基础设施建设** | 落地 `internal/gateway/server`、`internal/gateway/middleware`、`internal/gateway/router`（连接池/熔断/重试/`traceparent`）、`internal/gateway/ws`（单次序列化/三级剔除/注册表/`CloseGoingAway`）；暂不替换现有 `cmd/*` 入口 | 新包单测 + 竞态测试 + 熔断/重试/慢消费剔除专项测试全部通过 | 增量新增包，零侵入 |
| **Phase 2：分布式 `cmd/gateway` 切换** | 用 Hertz + `middleware` + `ShardRouter` 替换 `cmd/gateway/main.go` 中的 Echo；统一 `POST /order` / `DELETE /order/:id` 契约并兼容 `k6/load-test.js`；启用真实 `/readyz` 与优雅停机；更新 `deploy/k3s/gateway-and-services.yaml` 探针与 `preStop` | K3s `staging` 环境 k6 压测 + 强杀 `matching-core` Primary 切主验证 + Porcupine 线性一致性测试通过；对比切换前后 P99/CPU/RSS/GC | 切换回原 Echo 镜像或单 commit 回滚 `cmd/gateway/main.go` |
| **Phase 3：WS 引擎升级与分布式行情/私有服务补全** | 修复 `marketdata/aggregator.go:326` 档位总量缺陷；改造 `marketdata`（`atomic.Pointer` 快照、单次序列化、`HardEvict`、`U/u/pu` 区间序号）与 `privatedata` 解耦 `net/http`；将 `cmd/marketdata` 和 `cmd/privatedata` 替换为 Hertz + `internal/gateway/ws` 并接入上游事件流 | 1k/10k WS 广播压测 + 1% 慢消费者注入测试 + 客户端 5 步无损盘口对齐集成测试通过 | 按服务镜像独立回滚 |
| **Phase 4：单体 `internal/gateway/http` 迁移与清理 Echo** | 将 `internal/gateway/http/*.go`（6 个业务文件）与 7 个 `*_test.go` 迁移至 Hertz（`ut.PerformRequest` 替代 Echo `httptest`）；验证前端 `source/frontend`、模拟器 `internal/simulator` 与 NASDAQ ITCH 单轮全链路回放；`go mod tidy` 移除 `github.com/labstack/echo/v4` | 全仓库 `go test -v -race ./...` 全绿；前端端到端交互正常；NASDAQ ITCH 单轮完整文件回放无退化；`go.mod` 不再包含 `labstack/echo` | 独立 PR，可整阶段回滚 |

---

## 10. 测试、线性一致性与性能观测验收规范

严格按照 `AGENTS.md` 的测试与记录规范执行，所有基准、压测、故障注入日志与 `pprof` 均归档至 **`docs/testing/YYYY-MM-DD-hertz-gateway/`**：

### 10.1 正确性与线性一致性验证

1. **全量竞态检查**：`cd source/backend-final && go test -v -race ./...`。
2. **切主线性一致性（Porcupine）**：
   - 运行 `go test -v -race ./internal/distributed/...`，在强杀 `matching-core` Primary 并触发 `ShardRouter` 自动重试切主的场景下，验证下单/撤单历史满足线性一致性（无重复撮合、旧 Epoch 写入必被 Fencing 拒绝）。
3. **无损盘口差分与对齐验证**：
   - 保留并扩展 `internal/marketdata/orderbook_differential_test.go`，覆盖“同价位改单 + WS 缓冲 + REST 快照对齐 + 缺口重同步”全状态机路径。
4. **优雅停机与慢消费验证**：
   - 注入 1% 故意阻塞不读 Socket 的慢客户端，验证 2 秒内全部被精准剔除，其余 99% 正常客户端 P99 推送延迟无显著抖动、网关 RSS 无持续上涨；
   - `SIGTERM` 停机测试验证客户端收到 `CloseGoingAway (1001)` 且在途下单 0 报错丢失。

### 10.2 性能对比矩阵（Echo+原WS 基线 vs Hertz+新WS）

每次测试**无论性能上升还是下降**，均必须完整记录以下指标；如出现下降必须采集 CPU/Heap `pprof` 分析根因：

| 指标类别 | 必须采集的具体指标 | 对比场景 |
| :--- | :--- | :--- |
| **吞吐与延迟** | QPS、P50 / P95 / P99 / P999 端到端延迟、网关自身开销延迟（入口到 `matchingrpc` 发出） | REST 下单/撤单（k6 + `distload`）、REST 盘口查询（`GET /api/v1/depth`） |
| **WebSocket 扇出** | 1,000 / 10,000 连接下广播延迟 P99、单事件序列化耗时、慢消费者剔除耗时 | 行情高频增量广播、私有回报推送 |
| **内存与碎片** | 进程 RSS、Go HeapAlloc / HeapInuse / HeapIdle-HeapReleased（内存碎片指标）、`allocs/op`、`B/op` | 稳态压测 10 分钟 + 慢消费者冲击前后 |
| **GC 稳定性** | GC 频率（次/分）、STW 暂停 P99 / Max、GC CPU 占比 | 稳态压测与突发峰值 |
| **CPU 与索引负担** | 进程 CPU 核数消耗、JSON 编解码占比、Treap/Map 索引占比、Netpoll/epoll 系统调用占比 | `app-cpu.pprof` & `app-heap.pprof` 火焰图对比 |
| **NASDAQ ITCH 全链路** | 单轮完整文件（起点到 EOF，结束后清理停止；**严禁默认循环**；若确需 `-loop=true` 需在报告中注明轮数、预计时长与循环原因） | 单体/全链路回放回归对比 |

---

## 11. 评审确认清单（实施前需对齐）

进入 Phase 0 编码前，建议确认以下 4 项边界决策：

1. **迁移范围确认**：是否按 Phase 1~4 一次性规划覆盖**分布式 3 服务（`cmd/gateway`、`cmd/marketdata`、`cmd/privatedata`）+ 单体 `internal/gateway/http`** 以彻底清除 `echo/v4` 依赖，还是优先只落地分布式 3 服务、单体暂缓？
2. **WebSocket 底层库选择**：鉴于 `hertz-contrib/websocket` 已归档，是否在 `internal/gateway/ws` 中采用 **Hertz `adaptor` + 现有 `gorilla/websocket`**（零协议变动、最低风险），还是同步切换为 `coder/websocket`？
3. **分布式网关鉴权过渡期**：`cmd/gateway` 接入统一鉴权中间件（HMAC-SHA256 / JWT）后，是否保留一个仅限测试环境的开关（如 `GATEWAY_AUTH_MODE=strict|dev_bypass`），以便现有未携带签名的 `k6/load-test.js` 平滑过渡，还是同步改造压测脚本携带真实凭证？
4. **本地风控账本处置**：`cmd/gateway` 中现有的内存 `risk.NewShardedLedger(16)` 是否在本次迁移中按 `PreTradeRiskClient` 接口抽离（单副本压测可用，多副本通过配置关闭或对接后续独立风控服务）？
