# Submission Latency P0 修复与 8 小时 Soak

## 当前状态

P0 修复已构建并部署。Exchange、ITCH replay、observer 和监控服务均处于
`active/running`，8 小时观察窗口正在运行。

当前运行目录：

```text
/var/lib/crypto-exchange/nasdaq-multisymbol-soak/runs/20261208T163832Z
```

当前符号链接：

```text
/var/lib/crypto-exchange/nasdaq-multisymbol-soak/current
```

部署版本：

```text
BUILD_VERSION=c21457c+bounded-admission-20261209
```

对应提交：

```text
59c96f7 perf(soak): remove submission latency bottlenecks
c21457c perf(replay): bound p99 with weighted admission
a5ce3f3 fix(monitoring): keep latency panels populated
```

## 修复内容

- `AccountBatchStore.ReserveBatch` / `ReleaseReservations` 在等待结果前连续入队
  有界 chunk，消除逐 chunk 串行等待。
- Gateway 缓存已确保的账户和资产，避免每个 batch 重复调用 `EnsureAccounts`。
- MySQL DSN 启用 `interpolateParams=true`，热路径不再执行
  `COM_STMT_PREPARE` / `COM_STMT_CLOSE`。
- Owner 索引改为增量维护，`Orders` 改为 map，取消和成交清理不再扫描全部挂单。
- 一个 UDS batch 的成交统一通过 `SettleTrades` 提交。
- 动态 batch 预检池按 256 条任务分段，避免为每条微秒级任务创建一个 task。
- ITCH replay 使用有序批量 UDS、全局加权 in-flight 限制、batch timeout 和
  per-batch 延迟直方图。
- 最终准入参数为：

```text
-batch-size 256
-batch-delay 10ms
-max-inflight-commands 512
```

第一次运行时使用 `max-inflight-commands=4096`。吞吐已提升至约
`600.5 cmd/s`，但 p99 仍为约 `11.1s`。按 Little's Law 收紧 in-flight 后，
延迟回到约 2 秒量级。

## 初步结果

最终参数下，Prometheus 5 分钟窗口：

```text
batch latency p50       0.587 s
batch latency p95       1.448 s
batch latency p99       2.290 s
>10 s overflow ratio    0
account queue depth      0
account max transaction  1.483 s
sequencer in-flight      0
replay errors            0
```

完整 5 分钟稳态窗口：

```text
sequencer accepted      583.9 cmd/s
ITCH commands           589.1 cmd/s
account writer busy     99.5%
replay status p99       1.466 s
```

MySQL 10 秒增量：

```text
Com_stmt_prepare  0
Com_stmt_execute  0
Com_stmt_close    0
Com_commit        42
```

这说明 `interpolateParams=true` 已生效，账户提交仍在持续执行。

运行初期资源：

```text
Exchange RSS          ~902 MB
ITCH replay RSS       ~130 MB
Exchange goroutines   ~25k
replay goroutines     bounded by adaptive pool
service restarts      0
replay errors         0
```

注意：刚启动的前 5 分钟，`rate(...[5m])` 会包含无样本启动区间，吞吐会被低估。
窗口预热后使用 5 分钟速率；启动阶段同时参考 1 分钟速率和 `status.jsonl`。

## 下一瓶颈

账户单写者已接近满载，5 分钟利用率约 `99.5%`，但 account queue 仍为 `0`，
最大事务耗时约 `1.483s`。这说明 P0 已把等待从账户队列移到有界 replay 准入，
p99 由 `max-inflight-commands=512` 限制在约 2 秒。

继续提高吞吐需要 P1 集合式 SQL（减少每次 reservation 的 SQL 次数），或 P2
内存账户单写者加异步 MySQL projection。单纯继续提高 replay in-flight 或 worker
数量只会重新拉长 p99。

P1 集合式 reservation SQL 已完成，结果见：

```text
docs/testing/2026-12-09-account-set-based-batch/README.md
```

## 数据隔离

本次运行使用新的隔离数据库：

```text
crypto_exchange_p0r2
```

旧库 `crypto_exchange` 和第一轮调参库 `crypto_exchange_p0` 未删除，便于对照。
Exchange WAL 使用新的 `exchange` 目录，上一轮状态保存在：

```text
/var/lib/crypto-exchange/nasdaq-multisymbol-soak/exchange.archive-20261208T163254Z
/var/lib/crypto-exchange/nasdaq-multisymbol-soak/exchange.archive-20261208T163637Z
```

## 8 小时观察产物

observer 服务参数为 `28800 30`，每 30 秒采样一次，生成：

```text
runs/20261208T163832Z/status.jsonl
runs/20261208T163832Z/itch-replay.log
runs/20261208T163832Z/observer.jsonl
runs/20261208T163832Z/observer-errors.log
runs/20261208T163832Z/observer-summary.json
runs/20261208T163832Z/systemd-start.log
runs/20261208T163832Z/systemd-verify.log
runs/20261208T163832Z/profiles/
```

8 小时结束后重点检查 `observer-summary.json`、错误日志、进程重启次数、
RSS/GC、account 队列和事务延迟、ITCH 延迟分位数与 overflow ratio。

## 监控入口

Prometheus：

```text
http://127.0.0.1:9090
```

Grafana：

```text
http://127.0.0.1:3001
```

Dashboard UID：

```text
crypto-exchange-soak
```

核心查询：

```promql
histogram_quantile(
  0.99,
  sum(rate(crypto_exchange_itch_batch_duration_seconds_bucket[5m])) by (le)
)
```

```promql
sum(rate(crypto_exchange_sequencer_accepted_total[1m]))
```

```promql
max(crypto_exchange_account_queue_depth)
```

```promql
max(crypto_exchange_account_batch_max_duration_seconds)
```
