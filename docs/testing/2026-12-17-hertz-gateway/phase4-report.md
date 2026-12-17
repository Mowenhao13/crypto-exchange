# Hertz Gateway Phase 4 验证报告

- 日期：2026-12-18
- 工作树：`/home/halllo/projects/crypto-exchange-worktrees/hertz-gateway`
- 分支：`feat/hertz-gateway`
- 基线提交：`43e9f2c`
- Go：`go1.26.12 linux/amd64`

## 1. 范围

Phase 4 将单体 `internal/gateway/http` 从 Echo 迁移到 Hertz，并清理 Echo 依赖：

- REST handler 使用框架中立 `Context` 与 `HertzHandler`。
- WebSocket handler 使用 Hertz `adaptor` + `gorilla/websocket`，保留真实 Hijack 能力。
- 单体启动入口改为共享 `internal/gateway/server`。
- CORS 移至共享 Hertz 中间件，覆盖单体与分布式入口。
- Hertz Engine 增加 `PanicHandler` 兜底。
- 测试从 Echo `ServeHTTP` 改为 Hertz `ut.PerformRequest`；WS 使用真实 listener。
- `go.mod` / `go.sum` 删除 `github.com/labstack/echo/v4` 与 Echo 专属依赖。

## 2. 代码级验证

| 检查 | 结果 |
| :--- | :--- |
| `go vet ./...` | PASS |
| `go test ./... -count=1` | PASS |
| `go test -race ./... -count=1` | PASS |
| `rg "labstack/echo\|echo/v4" go.mod go.sum internal cmd` | 无结果 |
| `git diff --check` | PASS |

重点用例：

- `TestCORSAllowsConfiguredBrowserPreflight`
- `TestCORSRejectsUnconfiguredPreflightOrigin`
- `TestCORSPreflightOnSharedServer`
- `TestPanicHandlerWritesStableJSON`
- `TestPrivateWebSocketRequiresAuthentication`
- `TestPrivateWebSocketStreamsOrdersTradesAndBalances`
- `TestPrivateWebSocketStreamsWithdrawalStatusAndBalance`
- `TestPrivateWebSocketTopicPermissions`

Hertz WS 使用真实 listener，配置为：

```text
standard.NewTransporter
NoHijackConnPool = true
KeepHijackedConns = true
```

## 3. 性能与资源记录

### 3.1 Gateway 包测试

命令：

```bash
/usr/bin/time -v go test ./internal/gateway/http ./internal/gateway/middleware ./internal/gateway/server -count=1
```

结果：

```text
Elapsed: 6.12s
User CPU: 4.33s
System CPU: 1.05s
Max RSS: 444732 KB
Minor faults: 233676
Major faults: 43
Swaps: 0
Exit: 0
```

### 3.2 Gateway 包竞态测试

命令：

```bash
/usr/bin/time -v go test -race ./internal/gateway/http ./internal/gateway/middleware ./internal/gateway/server -count=1
```

结果：

```text
Elapsed: 33.11s
User CPU: 29.97s
System CPU: 1.96s
Max RSS: 562944 KB
Minor faults: 1042095
Major faults: 60
Swaps: 0
Exit: 0
```

说明：这是测试进程峰值，不是长期服务 RSS；不能替代 staging 稳态 RSS、HeapInuse、GC STW 与 pprof 对比。

### 3.3 Race 全仓

`go test -race ./... -count=1`：PASS。

其中 `internal/gateway/http` 耗时约 `32.34s`，`internal/marketdata` 约 `5.65s`。

## 4. 前端与运行时冒烟

前端构建在临时目录完成，未修改仓库依赖：

```text
next build: PASS
Compiled successfully
Generated 3/3 static pages
```

临时 Hertz 单体实例（独立端口、独立数据目录、systemd transient unit）：

- `/livez`：HTTP 200
- `/readyz`：HTTP 200
- 注册 / 登录：HTTP 201 / 200
- `GET /book/ETH`：HTTP 200，返回前端要求的 `Asks` / `Bids`
- `GET /trades/ETH`：HTTP 200
- `GET /users/:id`：HTTP 200
- `GET /users/:id/accounts`：HTTP 200
- `GET /order/:userID`：HTTP 200
- CORS 预检：HTTP 204，返回允许源、方法、Headers
- 私有 WS：完成握手并收到 `{"type":"ready",...}` 首帧

测试过程中发现并修正了临时实例市场配置与前端默认 `ETH` 不一致的问题；正式默认配置仍为 `ETH`/`BTC`，不需要代码变更。

## 5. NASDAQ ITCH 单轮完整回放

### 5.1 执行约束

- 源文件：`/home/halllo/S112825-v50.txt.gz`
- 源文件大小：约 4.5GB
- gzip 完整性：PASS
- 显式参数：`-loop=false`
- 清理：`-cleanup-on-exit`
- 目标：从文件起点读到 EOF，不循环

### 5.2 结果

**未通过。**

第一次运行在约 10 秒后发现大量 `insufficient available balance`，属于种子账户余额不足。随后补设 `EXCHANGE_SOAK_USER_START_ID=2000`、`EXCHANGE_SOAK_USER_COUNT=512` 与最大演示余额重跑，仍出现：

```text
ingest: remote append failed: gateway: unified account finalize: insufficient available balance
ingest: remote append failed: sequencer: unavailable
```

回放被主动停止，未到达 EOF；因此不能作为 Phase 4 全链路验收通过。

诊断产物：

- `phase4-itch-diagnostic-status.jsonl`
- `phase4-itch-diagnostic.log`

诊断轮次的关键指标（不是验收指标）：

```text
elapsed: 5s
messages: 577536
commands: 353059
errors: 353049
live_orders: 10
p99 latency: 1.335 ms
source_loops: 0
```

分析：

1. ITCH 价格与数量换算后会触发账户结算侧的余额不足，当前演示账户上限与回放规模不匹配。
2. 首轮余额不足后 sequencer 进入 unavailable，说明需要把回放前置地配置为足够余额，或在回放适配层对价格/数量做明确缩放。
3. 由于存在大量业务拒绝，本轮不能用于吞吐、P99、RSS 或 GC 的性能结论。
4. 这不是 Hertz 路由本身的失败；HTTP/WS 路由、CORS、私有 WS 已通过独立冒烟。

## 6. 未完成门禁

以下项目仍未完成，不能宣称 Phase 4 全部验收通过：

- NASDAQ ITCH 单轮完整文件到 EOF 的成功回放。
- staging 环境 k6 持续压测。
- 1k/10k 真实 WebSocket 连接压测。
- 10 分钟以上稳态 RSS / GC / pprof 对比。
- Porcupine 强杀 Primary 切主故障注入。

## 7. 结论

Phase 4 的代码迁移和本地可执行验证已通过：Echo 已移除，单体入口、REST、CORS、私有 WS、全仓测试与 race 均正常。

真实 NASDAQ ITCH 全链路在当前环境因余额模型与回放参数不匹配而失败，需在 staging 完成余额预置/缩放策略后用 `-loop=false` 从头到尾重跑并达到 EOF，才能满足最终验收门禁。
