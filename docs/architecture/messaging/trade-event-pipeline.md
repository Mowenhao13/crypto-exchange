# TradeEvent Kafka 持久化链路

## 1. 总体流程

```text
Matching Core
  -> engine.EventQueue
  -> WAL / local outbox
  -> Dispatcher bounded local queue
  -> JSON payload
  -> Kafka trade-events
       -> trade-events-clickhouse-v1
       -> trade-events-mysql-v1
```

撮合核心只组装并发布不可变 `TradeEvent`。数据库、Kafka 客户端和消费者都不进入
撮合单写者热路径。

## 2. Dispatcher

`internal/messaging/kafka.Dispatcher` 从本地 outbox 的独立 cursor 读取事件，并
放入有界内存队列：

- 默认队列容量 4096 条 outbox record。
- 每批最多 1000 条成交或 500ms 强制 flush。
- 每个市场使用独立 cursor：
  - `kafka-trade-events-btc`
  - `kafka-trade-events-eth`
- 本地 outbox 是完整事件源。Dispatcher 只有在 Kafka `acks=all` 成功后才推进
  cursor；Kafka 不可用时 cursor 不前进，不会丢成交。
- 进程在 Kafka 已确认、cursor 尚未落盘之间崩溃时，重启后会重复投递，由两个
  存储消费者按 `trade_id` 幂等收敛。

消息使用 symbol 作为 Kafka key，保证同一交易对的事件进入同一分区并保持发送顺序。
当前序列化格式为 JSON。消息同时携带整数真值和十进制字符串：下游计算、数据库
写入使用 `price_ticks`、`qty_lots`、`quote_units`，人类可读接口使用
`price`、`qty`、`quote_qty`。所有金额语义都附带 scale 元数据，不依赖
`float64`。Producer 使用 Snappy 压缩；在小消息场景下，它比当前 Go 客户端的历史
LZ4 解压路径占用更低的内存。

Payload 主要字段：

```json
{
  "version": 2,
  "trade_id": 123456789,
  "symbol": "BTCUSDT",
  "price": "100000.12500000",
  "qty": "0.50000000",
  "quote_qty": "50000.06250000",
  "price_ticks": "10000012500000",
  "qty_lots": "50000000",
  "quote_units": "50000062500",
  "price_scale": 8,
  "qty_scale": 8,
  "quote_scale": 6,
  "scale_version": 1,
  "maker_user_id": 7,
  "maker_order_id": 8001,
  "taker_user_id": 8,
  "taker_order_id": 8002,
  "aggressor_side": "BUY",
  "created_at_unix_micros": 1764637323123000
}
```

## 3. Trade ID

`trade_id` 在写入本地 outbox 之前分配，并随 outbox record 持久化：

- 使用现有 `OrderIDSequencer` 的同一 Snowflake 分配器，避免两个独立进程内
  generator 产生相同 `timestamp + node + sequence`。
- Dispatcher 重试、Kafka 重投和消费者重启都复用同一个 ID。
- 每次进程启动会扫描两个市场的本地 outbox，恢复已持久化的成交 ID 高水位。
- 当前 outbox 不自动截断；后续引入截断时需要独立持久化 ID 高水位或接入集中
  发号服务。

## 4. ClickHouse Consumer

Consumer Group：

```text
trade-events-clickhouse-v1
```

行为：

- 读取原始 `TradeEvent`。
- 最多攒 1000 条或等待 500ms。
- 通过 ClickHouse HTTP 接口执行 `INSERT ... FORMAT JSONEachRow` 微批写入。
- `ReplacingMergeTree` 按 `(symbol, created_at, trade_id)` 最终去重。
- 写入成功后才提交 Kafka offset。
- 多次重试仍失败时，原消息写入 `trade-events.clickhouse.dlq`，随后提交原 offset。

ClickHouse HTTP 批量 INSERT 与 Native Protocol 使用相同的服务端写入路径。当前
选择 HTTP 是为了避免为单个消费者引入额外 native driver 依赖。

## 5. MySQL Consumer

Consumer Group：

```text
trade-events-mysql-v1
```

一条 Kafka 消息展开为两条用户成交：

- Maker：Maker 的 `user_id`、`order_id`、成交方向和 `role=MAKER`。
- Taker：Taker 的 `user_id`、`order_id`、主动方向和 `role=TAKER`。

`ShardedTradeDAO` 按 `user_id % shard_count` 路由。当前只配置一个 MySQL shard，
但写接口已经支持多 shard：

- 每个 shard 使用本地事务批量插入。
- 唯一键为 `(user_id, trade_id, order_id)`。
- 批内先按唯一键去重；跨批重复使用
  `ON DUPLICATE KEY UPDATE trade_id = trade_id`，不显式更新自增主键。
- 写入后在同一事务内重新读取并逐字段核对。相同唯一键但 symbol、side、role、
  price_ticks、qty_lots、quote_units、scale 元数据、fee、fee_asset 或时间
  不一致时，返回不可重试的
  `ErrIdempotencyConflict`，该消息直接进入 MySQL DLQ。
- 不同 user 可能落在不同 shard，因此不假设跨 shard 原子事务；依靠幂等和重试
  最终收敛。
- 手续费当前固定为 `0`，`fee_asset` 为空字符串，字段保留供后续费率模块使用。

## 6. 重试和 DLQ

每个 Consumer 的默认策略：

- 初始处理加最多 10 次重试。
- 重试间隔从 250ms 指数增长，单次上限 5s。
- 锁等待和死锁由 MySQL 事务层退避重试。
- 幂等冲突不重试，直接走 DLQ，避免错误内容被无限重放。
- 整批失败后拆成单条处理，避免一条坏消息拖累整批。
- 单条仍失败时写入对应 DLQ。
- DLQ 写入失败则不提交 offset，Consumer 重启后继续重试。

DLQ 消息保留：

- 原始 key 和 value。
- 原始 headers。
- `original-topic`、`original-partition`、`original-offset`。
- `dlq-consumer`、`failure-time`、`failure-reason`。

处理 DLQ 时应先修复根因，再把原 value 重放到 `trade-events`。由于目标存储幂等，
重复重放不会造成账目翻倍。

## 7. 积压监控与告警

两个 Consumer 每 5 秒读取一次 Kafka consumer lag：

- 默认 warning 阈值：1000。
- 默认 critical 阈值：10000。
- 日志字段：`consumer`、`group`、`lag`、`warn_at`、`crit_at`。
- warning 使用 `WARN` 级别，critical 使用 `ERROR` 级别，可直接接入现有日志告警。

阈值可通过 `/etc/crypto-exchange/kafka.env` 调整：

```sh
KAFKA_LAG_WARN=1000
KAFKA_LAG_CRITICAL=10000
KAFKA_LAG_POLL_INTERVAL=5s
```

MySQL 锁等待或 ClickHouse merge 压力会先表现为对应 group 的 lag 上升，不会直接
阻塞撮合核心。当前告警仅覆盖 Kafka Consumer lag；local outbox cursor 与
Dispatcher queue 的指标日志属于后续 staging 监控扩展。

## 8. 运维检查

```sh
/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --list

/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --describe \
  --group trade-events-mysql-v1

/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --describe \
  --group trade-events-clickhouse-v1
```

`LAG` 是该 group 尚未消费的消息总数，是下游写入变慢时最直接的积压水位。

## 9. 成交完整性对账

`cmd/tradereconcile` 从 ClickHouse 读取最近窗口内的公共 `trade_id`，再在 MySQL
各分片中聚合每个 `trade_id` 的：

- 总行数。
- Maker 行数。
- Taker 行数。

只有 `total=2 AND maker=1 AND taker=1` 才视为完整。定时任务每天执行一次：

- `deploy/systemd/crypto-exchange-trade-reconcile.service`
- `deploy/systemd/crypto-exchange-trade-reconcile.timer`

人工执行：

```sh
set -a
source /etc/crypto-exchange/mysql.env
source /etc/crypto-exchange/clickhouse.env
set +a
cd source/backend-final
TRADE_RECONCILE_LOOKBACK=24h TRADE_RECONCILE_LIMIT=10000 \
  go run ./cmd/tradereconcile
```

发现缺行或角色不完整时命令退出码为 1，便于 systemd、CI 或告警系统捕获。

安装定时任务：

```sh
sudo groupadd --system crypto-exchange
sudo useradd --system \
  --gid crypto-exchange \
  --home-dir /nonexistent \
  --shell /usr/sbin/nologin \
  crypto-exchange

sudo chgrp crypto-exchange \
  /etc/crypto-exchange/mysql.env \
  /etc/crypto-exchange/clickhouse.env
sudo chmod 0640 \
  /etc/crypto-exchange/mysql.env \
  /etc/crypto-exchange/clickhouse.env

cd source/backend-final
go build -o /tmp/crypto-exchange-trade-reconcile ./cmd/tradereconcile
sudo install -m 0755 \
  /tmp/crypto-exchange-trade-reconcile \
  /usr/local/bin/crypto-exchange-trade-reconcile

cd ../..
sudo install -m 0644 \
  deploy/systemd/crypto-exchange-trade-reconcile.service \
  deploy/systemd/crypto-exchange-trade-reconcile.timer \
  /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now crypto-exchange-trade-reconcile.timer
```

默认每天 02:30 执行，随机延迟最多 5 分钟。手工验证：

```sh
sudo systemctl start crypto-exchange-trade-reconcile.service
sudo systemctl status crypto-exchange-trade-reconcile.service
sudo journalctl -u crypto-exchange-trade-reconcile.service -n 100
```
