# Hertz Gateway Phase 0~2 验证报告

- 日期：2026-12-17
- 工作树：`/home/halllo/projects/crypto-exchange-worktrees/hertz-gateway`
- 分支：`feat/hertz-gateway`
- 基线：`distributed-migration@6c9c54a`
- Go：`go1.26.12 linux/amd64`

## 1. 依赖选型

| 组件 | 版本 | 结论 |
| :--- | :--- | :--- |
| CloudWeGo Hertz | `v0.10.6` | 编译通过 |
| Sonic | `v1.16.0` | 编译通过，兼容自定义 `UnmarshalJSON` |
| gorilla/websocket | `v1.5.0` | 保留，经 Hertz `adaptor` 升级 |

下载期间 `proxy.golang.org` 超时，切换 `GOPROXY=https://goproxy.cn,direct` 后完成依赖获取。该问题属于构建网络环境，不是代码性能问题。

## 2. Phase 0 验证项

### 2.1 Sonic 兼容性

- 用例：`TestSonicMatchesEncodingJSONForPlaceOrder`
- 覆盖：
  - 标准字段 `symbol/user_id/price_ticks/qty_lots`
  - 兼容字段 `market/userID/price/size/clientOrderId`
  - 数字与字符串形式的计数字段
- 结果：Sonic 与 `encoding/json` 解析结果一致。

### 2.2 Hertz + adaptor + gorilla/websocket

- 用例：`TestHertzAdaptorGorillaUpgrade`
- 使用 `server.WithTransport(standard.NewTransporter)` 建立真实 TCP 监听，完成 WebSocket Upgrade，并读取服务端帧。
- 结论：**含 WS 的服务当前应显式使用 `standard.NewTransporter`**，同时设置：
  - `NoHijackConnPool = true`
  - `KeepHijackedConns = true`

## 3. Phase 1 基础设施

新增包：

- `internal/gateway/server`
  - Hertz 显式配置、Sonic 渲染、探针、优雅停机
- `internal/gateway/middleware`
  - Recovery、RequestID、Tracing、InFlight、Per-UID RateLimit、TradingGate
- `internal/gateway/router`
  - `matchingrpc.Client` 固定连接池
  - 每 shard/endpoint 三态熔断器
  - Epoch 每次重试刷新
  - 仅幂等请求允许未知结果重试
  - `traceparent` 注入
- `internal/gateway/ws`
  - `HardEvict` / `ConflateLatest` / `HighWaterEvict`
  - 单写协程
  - 连接注册表
  - `CloseGoingAway (1001)`
- `internal/gateway/distributed`
  - REST DTO、静态校验、风险适配接口、HTTP handlers

专项单测：

- `TestShardRouterRefreshesEpochAfterLeaderChange`
- `TestShardRouterDoesNotRetryNonIdempotentNetworkFailure`
- `TestShardRouterRetriesIdempotentNetworkFailure`
- `TestCircuitBreakerOpensAndHalfOpenRecovers`
- `TestRegistryHardEvictsSlowConsumer`
- `TestConflateLatestKeepsNewestFrame`
- `TestInFlightRejectsWhenSaturated`
- `TestTradingGateModes`
- `TestRateLimitPerUID`

## 4. Phase 2 分布式 Gateway 切换

`cmd/gateway/main.go` 已从 Echo 切换为 Hertz：

- `/livez`、`/readyz`
- `/routes`、`/infrastructure`
- `POST /accounts/:userID/credit`
- `GET /accounts/:userID/balance`
- `POST /order`
- `DELETE /order/:id`

行为变化：

- `/readyz` 由真实 `control.Snapshot`/ShardRouter 健康状态决定。
- 下单请求总预算 1500ms；单次 matching RPC 400ms。
- 默认每 shard 8 条连接，替代单连接互斥串行。
- `DELETE /order/:id` 兼容 `symbol` 与 `market` 查询参数。
- `POST /order` 兼容 `market/price/size` 旧压测字段。
- 本地 `ShardedLedger` 通过 `PreTradeRiskClient` 显式接入，单副本过渡用途；多副本生产必须禁用或替换为独立风险服务。

K3s：

- `gateway` 增加 `/livez` liveness、`/readyz` readiness。
- `terminationGracePeriodSeconds: 15`
- `preStop` 等待 3 秒用于 Endpoints 摘流。

## 5. 测试执行记录

命令：

```bash
cd source/backend-final
go test -race ./internal/gateway/...
go test -race ./internal/matchingrpc ./internal/distributed
go test ./cmd/gateway
```

当前结果：相关包全部通过。

本阶段未执行：

- 10,000 WebSocket 连接压测
- K3s staging 强杀 Primary / Porcupine 全链路
- NASDAQ ITCH 单轮完整文件回放
- 前后性能对比（QPS、P99、RSS、GC、CPU、pprof）

因此不能宣称 Phase 2 的 staging 验收门禁已完成。当前结论仅为：**Phase 0 PoC 与 Phase 1/2 代码级验证通过**。

## 6. 已知缺口与风险

1. `internal/gateway/ws` 的高水位目前是告警记录，满队列才断开，符合设计但尚未接 Prometheus 指标。
2. Hertz 中间件 Metrics 尚未接入 `internal/observability` 的 OTel 指标；当前先完成行为护栏。
3. 分布式 `cmd/marketdata`、`cmd/privatedata` 仍为 Echo，属于 Phase 3。
4. 单体 `internal/gateway/http` 仍保留 Echo，属于 Phase 4。
5. 真实切主重试依赖控制面 Watch 在约 30ms 内刷新；需要 staging 故障注入确认实际切换时延。
6. 本地风险账本仅适合单副本过渡；多副本下仍存在跨 Pod 超卖风险。
