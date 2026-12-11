# Agent Guide: Grafana and NASDAQ Replay

本文供 Agent 快速启动监控、运行 NASDAQ ITCH replay、调整 Grafana dashboard
和理解常用指标。目标是让 Agent 在不破坏现有 state 的前提下完成日常监控与测试。

更完整的指标说明见：

- [当前 dashboard 逐项指标说明](../monitoring/soak-dashboard-metrics.md)
- `docs/architecture/market-data/nasdaq-multisymbol-dashboard.md`
- `docs/architecture/market-data/ordered-batch-ingest.md`
- `docs/architecture/market-data/submission-latency-p99-diagnosis.md`
- `docs/architecture/market-data/p2-soak-remaining-bottlenecks-diagnosis.md`
- `docs/architecture/market-data/projection-backpressure-p99-diagnosis.md`
- `docs/architecture/storage/sharded-full-persistence-design.md`
- `docs/architecture/market-data/sharded-soak-8h-diagnosis-and-speedup.md`
- `docs/architecture/storage/unified-wal-merge-and-lowrate-p99-diagnosis.md`

这些文档分别说明架构、存储和故障诊断背景；本文档是当前 dashboard 的逐项操作说明。


## Quick Facts

| 项目 | 值 |
| --- | --- |
| NASDAQ state root | `/data/crypto-exchange-data/nasdaq-multisymbol-soak` |
| ITCH source | `/data/nasdaq/2025-11-28/S112825-v50.txt.gz` |
| Market list | `/data/crypto-exchange-data/nasdaq-multisymbol-soak/markets.list` |
| Exchange metrics | `http://127.0.0.1:39090/metrics` |
| Replay metrics | `http://127.0.0.1:39091/metrics` |
| Replay control | `http://mowenhao.tailb3fb0f.ts.net:39092/` |
| Prometheus | `http://127.0.0.1:9090` |
| Grafana | `http://mowenhao.tailb3fb0f.ts.net:3001` |
| Grafana bind address | `100.110.246.22:3001` (Tailscale only) |
| Dashboard | `http://mowenhao.tailb3fb0f.ts.net:3001/d/crypto-exchange-soak` |
| Dashboard UID | `crypto-exchange-soak` |
| Dashboard source | `deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json` |

Grafana 使用现有管理员账号登录。不要将密码写入仓库或本文档。

## Start Monitoring

只启动或检查监控栈时，不需要重启 Exchange 或 replay。

```bash
sudo systemctl start \
  crypto-exchange-kafka-exporter.service \
  crypto-exchange-prometheus.service \
  crypto-exchange-grafana.service
systemctl is-active \
  crypto-exchange-kafka-exporter.service \
  crypto-exchange-prometheus.service \
  crypto-exchange-grafana.service

curl -fsS http://mowenhao.tailb3fb0f.ts.net:3001/api/health | jq
curl -fsS http://127.0.0.1:9090/-/ready
```

检查端口：

```bash
ss -ltnp | grep -E ':(3001|9090|9308)\b'
```

监控配置来源：

```text
deploy/monitoring/compose.yaml              # 可选 Docker 参考，不作为本机部署方式
deploy/monitoring/install-native.sh          # 本机原生安装器
/opt/crypto-exchange/monitoring/             # 已安装配置和 dashboard
```

如需完整重新安装监控、二进制和 systemd unit：

```bash
sudo bash deploy/soak/install.sh
```

注意：`install.sh` 不仅启动监控，还会构建并安装 Exchange、ITCH replay 和
other soak binaries，并更新 `/etc/crypto-exchange/soak.env`。

## Dashboard Access

直接打开：

```text
http://mowenhao.tailb3fb0f.ts.net:3001/d/crypto-exchange-soak
```

Grafana 只监听 Tailscale 地址，Mac 可直接通过该 MagicDNS 名称访问。管理员密码
保存在 `/etc/crypto-exchange/grafana.env`，请使用 `sudo` 读取，不要写入仓库。

检查 Prometheus 是否成功抓取 Exchange、replay 和 replayctl：

```bash
curl -fsSG http://127.0.0.1:9090/api/v1/query \
  --data-urlencode 'query=up{job=~"crypto-exchange.*"}'
```

预期看到：

```text
crypto-exchange       1
crypto-exchange-soak  1
crypto-exchange-replayctl 1
```

## Start NASDAQ Replay

服务关系：

```text
crypto-exchange.service
  -> crypto-exchange-itchreplay.service
     -> crypto-exchange-itch-observer.service
```

启动顺序必须是 Exchange、ITCH replay、observer。

```bash
sudo systemctl start crypto-exchange.service

until curl -fsS http://127.0.0.1:39090/readyz >/dev/null; do
  sleep 1
done

sudo systemctl start crypto-exchange-itchreplay.service

until curl -fsS http://127.0.0.1:39091/readyz >/dev/null; do
  sleep 1
done

sudo systemctl start crypto-exchange-itch-observer.service
```

检查状态：

```bash
systemctl is-active \
  crypto-exchange.service \
  crypto-exchange-itchreplay.service \
  crypto-exchange-itch-observer.service \
  crypto-exchange-kafka-exporter.service \
  crypto-exchange-prometheus.service \
  crypto-exchange-grafana.service
```

## Run Replay From Grafana

`Crypto Exchange Soak` dashboard 顶部提供：

```text
Replay Control
Start Replay
Stop Replay
```

控制服务：

```text
http://mowenhao.tailb3fb0f.ts.net:39092/
systemd: crypto-exchange-replayctl.service
source: cmd/replayctl
```

启动操作不会直接在旧订单簿上重放，而是执行：

1. 停止 observer 和 replay；
2. 停止 Exchange；
3. 将旧 `nasdaq-multisymbol-soak/exchange` 归档；
4. 创建空 Exchange state；
5. 启动 Exchange 并等待 `39090/readyz`；
6. 启动一轮完整 ITCH replay 并等待 `39091/readyz`；
7. 启动 observer。

默认保留最近 3 个 Exchange 归档。控制服务只接受 POST 确认操作，并限制在本机
与 Tailscale `100.64.0.0/10` 网段访问。

## Current Replay Run

不要硬编码时间戳，通过 `current` symlink 获取当前 run：

```bash
run=$(sudo readlink -f /data/crypto-exchange-data/nasdaq-multisymbol-soak/current)
echo "$run"
```

常用文件：

```text
$run/status.jsonl
$run/itch-replay.log
$run/observer.jsonl
$run/systemd-start.log
$run/summary.json
$run/result.json
$run/profiles/
```

实时查看：

```bash
run=$(sudo readlink -f /data/crypto-exchange-data/nasdaq-multisymbol-soak/current)
sudo tail -f "$run/status.jsonl"
sudo tail -f "$run/itch-replay.log"
```

只查看最新状态：

```bash
run=$(sudo readlink -f /data/crypto-exchange-data/nasdaq-multisymbol-soak/current)
sudo tail -1 "$run/status.jsonl" | jq
```

## Safe Restart From A Fresh Source

ITCH loader 每次启动都会从 ITCH 文件开头重新消费。如果 Exchange 中仍保留上一轮
的订单与 WAL index，直接重启 replay 会造成 order ref 和订单状态冲突。

如果只是重启监控，不要执行本节。

如果要从头重放 ITCH，必须先停止服务并归档旧 Exchange state：

```bash
sudo systemctl stop crypto-exchange-itch-observer.service
sudo systemctl stop crypto-exchange-itchreplay.service
sudo systemctl stop crypto-exchange.service

stamp=$(date -u +%Y%m%dT%H%M%SZ)
state=/data/crypto-exchange-data/nasdaq-multisymbol-soak

old_run=$(sudo readlink -f "$state/current")
printf '%s\n' "$old_run" |
  sudo tee "$state/previous-run-$stamp.txt" >/dev/null

sudo mv "$state/exchange" "$state/exchange.archive-$stamp"
sudo install -d \
  -o crypto-exchange \
  -g crypto-exchange \
  -m 0750 \
  "$state/exchange"
```

不要删除 archive。测试记录需要保留。

然后重新执行“Start NASDAQ Replay”的启动顺序。

## Replay Configuration

systemd unit：

```text
deploy/systemd/crypto-exchange-itchreplay.service
/etc/systemd/system/crypto-exchange-itchreplay.service
```

关键参数：

```text
-duration 8h
-speed 100000
-loop=false
-state-root /data/crypto-exchange-data/nasdaq-multisymbol-soak
-prepartition-dir /data/crypto-exchange-data/nasdaq-multisymbol-soak/prepartitioned
-partition-plan /data/crypto-exchange-data/nasdaq-multisymbol-soak/partition-plan.json
-pin-cpus
-queue-depth 262144
-batch-size ${REPLAY_BATCH_SIZE}
-max-batch-commands ${REPLAY_MAX_BATCH_COMMANDS}
-batch-delay 10ms
-max-inflight-commands 4096
-adaptive-rate
-initial-rate ${REPLAY_RATE}
-min-rate ${REPLAY_RATE}
-max-rate ${REPLAY_RATE}
-max-outstanding 65536
-max-outstanding-per-worker 65536
-max-outstanding-per-market 32768
-max-outstanding-ultra-hot-market 32768
-max-outstanding-active-market 4096
-max-outstanding-normal-market 256
-max-outstanding-cold-market 64
-ultra-hot-peak-messages 100000
-active-market-peak-messages 10000
-normal-market-peak-messages 1000
-all-symbols
-markets-file .../markets.list
-source .../S112825-v50.txt.gz
```

Exchange 统一使用分片完整持久化，不再支持 lightweight 分支：

```text
EXCHANGE_PERSISTENCE_SHARDS=32
EXCHANGE_PARTITION_PLAN=/data/crypto-exchange-data/nasdaq-multisymbol-soak/partition-plan.json
EXCHANGE_ACCOUNT_BALANCE_PROJECTION_INTERVAL=100ms
EXCHANGE_OUTBOX_WRITE_BATCH_SIZE=1024
EXCHANGE_PRIVATE_DATA_ENABLED=false
EXCHANGE_SOAK_DISABLE_MYSQL_CONSUMER=true
```

Unified Command WAL 是唯一写入路径：成交结算、终态撤单解冻和账户原语都由
Command WAL 序号推进。独立 Clearing consumer、Account WAL writer 和
projection cursor 已移除。余额通过脏余额 compact projection 异步 UPSERT 到
MySQL，Kafka Dispatcher 继续按 shard 独立 cursor 推进。

分区计划由安装脚本生成：

```text
/data/crypto-exchange-data/nasdaq-multisymbol-soak/partition-plan.json
```

预分区 replay 文件由安装脚本生成：

```text
/data/crypto-exchange-data/nasdaq-multisymbol-soak/prepartitioned
```

手工生成：

```bash
sudo -u crypto-exchange /usr/local/bin/crypto-exchange-itchsplit \
  -source /data/nasdaq/2025-11-28/S112825-v50.txt.gz \
  -partition-plan /data/crypto-exchange-data/nasdaq-multisymbol-soak/partition-plan.json \
  -output /data/crypto-exchange-data/nasdaq-multisymbol-soak/prepartitioned
```

预分区 manifest 的 `partition_messages` 总和必须等于完整 ITCH 消息数。

需要按最新 ITCH 分布重建时：

```bash
sudo ITCH_REBUILD_PARTITION_PLAN=true deploy/soak/install.sh
```

分区模型、CPU 绑定和 Exchange 当前边界见：

```text
docs/architecture/market-data/replay-partitioning.md
```

运行环境变量：

```text
/etc/crypto-exchange/soak.env
/etc/crypto-exchange/replay-rate.env
```

固定速率回放：

```bash
sudo env \
  RATES="15000 30000 60000 100000" \
  WARMUP_SECONDS=90 \
  STAGE_SECONDS=180 \
  BATCH_SIZE=128 \
  MAX_BATCH_COMMANDS=64 \
  /usr/local/libexec/crypto-exchange-rate-sweep
```

高速 batch profile：

```bash
sudo env \
  RATES="60000 100000 150000" \
  BATCH_SIZE=512 \
  MAX_BATCH_COMMANDS=512 \
  /usr/local/libexec/crypto-exchange-rate-sweep
```

结果与瓶颈分析：

```text
docs/deployment/native-nasdaq-deployment.md
docs/testing/2026-12-11-native-nasdaq-deploy/rate-sweep-analysis.md
```

查看生效参数：

```bash
systemctl cat crypto-exchange-itchreplay.service
sudo grep -E '^(EXCHANGE_|BUILD_VERSION)' /etc/crypto-exchange/soak.env
```

## Modify A Dashboard

仓库 JSON 是唯一 source of truth。Grafana provisioning 关闭了 UI update：

```text
allowUiUpdates: false
```

不要直接修改 `/opt` 中的 dashboard 作为最终改动。

编辑：

```text
deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json
```

新增 panel 时：

1. 使用唯一 `id`。
2. 设置明确的 `gridPos.x/y/w/h`，避免重叠。
3. datasource 使用 `uid: prometheus`。
4. 避免无界 `market` label cardinality。
5. 0 值计数器可加 `or vector(0)`，但不要用它掩盖错误 PromQL。

验证 JSON：

```bash
jq -e . deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json >/dev/null
```

检查 panel 数量：

```bash
jq '[.panels[] | select(.type != "row")] | length' \
  deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json
```

验证 PromQL：

```bash
curl -fsSG http://127.0.0.1:9090/api/v1/query \
  --data-urlencode 'query=up{job=~"crypto-exchange.*"}'
```

部署 dashboard：

```bash
sudo install -m 0644 \
  deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json \
  /opt/crypto-exchange/monitoring/grafana/dashboards/crypto-exchange-soak.json

sudo systemctl restart crypto-exchange-grafana

curl -fsS http://mowenhao.tailb3fb0f.ts.net:3001/api/health
```

确认部署文件和仓库文件一致：

```bash
sha256sum \
  deploy/monitoring/grafana/dashboards/crypto-exchange-soak.json \
  /opt/crypto-exchange/monitoring/grafana/dashboards/crypto-exchange-soak.json
```

## Panel Quick Reference

| # | Panel | 含义 |
| --- | --- | --- |
| 1 | Metrics Targets | Prometheus 是否抓取到 Exchange 和 replay |
| 2 | Soak Throughput and Errors | ITCH messages、commands、errors、trades 速率 |
| 3 | Submission Latency p99 | 完整 UDS batch 端到端 p99 |
| 4 | Matching State and Queues | 活跃订单和主要队列 |
| 5 | Memory | RSS、runtime memory、GC goal、GOMEMLIMIT |
| 6 | Goroutines and File Descriptors | goroutine 与 FD 数量 |
| 7 | Durability Progress | durable WAL index 和 latest index |
| 8 | NASDAQ Market Coverage | 配置市场、活跃市场、总挂单、ITCH logical orders |
| 9 | Top Active NASDAQ Markets | 已发布市场中的 top 10 挂单数 |
| 10 | Unified Account and Projection Pressure | 统一命令吞吐、账户 index、projection command/time lag/error |
| 11 | NASDAQ Market Depth Coverage | 全市场 bid/ask level 总量 |
| 12 | Sequencer Admission and Rejections | accepted、sequenced 和三类拒绝 |
| 13 | Submission Latency Quantiles | 完整提交链路 p50/p95/p99 |
| 14 | ITCH Command Pipeline | message/s、command/s、ITCH error/s |
| 15 | WAL Throughput and Durability Lag | WAL batch、record、durability lag |
| 16 | Unified Account Errors and Lag | 账户 domain error 与 compact projection command/time lag |
| 17 | Process CPU, Threads and FDs | CPU cores、OS threads、FD |
| 18 | NASDAQ Market Participation | 活跃覆盖率、已发布市场序列、平均挂单 |
| 19 | Top Market Order Concentration | top 12 已发布市场挂单数 |
| 20 | Top Market Depth Imbalance | bid/ask level 数量差最大的市场 |
| 21 | Queue Saturation and Backpressure | 全链路队列水位 |
| 22 | Error Taxonomy | sequencer、account、ITCH 错误分类 |
| 23 | Submission Latency Overflow | 超过 10 秒的 batch 延迟样本比例 |

## Important Metrics

完整 UDS 提交延迟使用 v2 histogram：

```text
crypto_exchange_itch_batch_duration_seconds_bucket
```

Bucket boundaries：

```text
0.001, 0.005, 0.01, 0.025, 0.05, 0.1,
0.25, 0.5, 1, 2.5, 5, 10, 15, 30, 60, 120, 300
```

p99：

```promql
histogram_quantile(
  0.99,
  sum(rate(crypto_exchange_itch_batch_duration_seconds_bucket[5m])) by (le)
)
```

超过 10 秒 overflow ratio：

```promql
1 -
max(rate(
  crypto_exchange_itch_batch_duration_seconds_bucket{
    le=~"10(\\.0)?"
  }[5m]
))
/
max(rate(
  crypto_exchange_itch_batch_duration_seconds_bucket{
    le="+Inf"
  }[5m]
))
```

注意：

- `Submission Latency` 包含 batch collection、UDS、account、WAL、matching 和响应。
- 它不是纯 matching engine latency。
- 新版延迟 histogram 每个 UDS batch 只记录一个样本，并单独记录 batch size。
- `status.jsonl` 的 latency 是 per-batch，数值可能低于 Prometheus command-level p99。

## Common Checks

### Dashboard 无数据

```bash
systemctl is-active \
  crypto-exchange.service \
  crypto-exchange-itchreplay.service \
  crypto-exchange-kafka-exporter.service \
  crypto-exchange-prometheus.service \
  crypto-exchange-grafana.service

curl -fsS http://127.0.0.1:39090/readyz
curl -fsS http://127.0.0.1:39091/readyz

curl -fsSG http://127.0.0.1:9090/api/v1/query \
  --data-urlencode 'query=up{job=~"crypto-exchange.*"}'
```

### Replay queue 增长

检查：

```text
crypto_exchange_itch_queue_depth
crypto_exchange_account_queue_depth
crypto_exchange_sequencer_in_flight
crypto_exchange_sequencer_ingress_queue_depth
crypto_exchange_sequencer_ordering_queue_depth
```

如果 sequencer 队列为 0 但 ITCH queue 和 account queue 高，优先检查 account
single writer 与 MySQL，而不是 sequencer。

### p99 固定在一个 bucket 边界

检查：

```text
Submission Latency Overflow (>10s)
```

如果 overflow ratio 很高，表示大多数样本落入更高或 overflow bucket。不要只根据
p50/p95/p99 判断，应同时查看 bucket 分布和该比例。

### Replay 启动即出现 order not found

通常表示 Exchange 仍保留上一轮订单状态，但 loader 已从 ITCH 文件开头重放。
停止服务并按照“Safe Restart From A Fresh Source”归档 Exchange state。

## Safety Rules

- 不要直接删除 `exchange.archive-*`、run 目录或 state。
- 不要在 replay 运行时替换 Exchange state。
- 不要只重启 replay 而继续使用上一轮 Exchange orderbook。
- 不要直接修改 `/opt` dashboard 后忘记更新仓库 JSON。
- 不要对主数据库执行 integration test 中的 `resetDatabase`。
- 修改配置后使用 `systemctl cat` 和 `/status` 验证实际生效值。
- 每次测试都保留 `status.jsonl`、observer 日志和关键 Prometheus 结果。

