# Kafka 单机非容器部署

## 1. 部署范围

- 部署方式：Apache Kafka 4.3.2 tarball，Ubuntu 20.04 systemd 管理，不使用容器。
- 运行模式：单节点 KRaft broker + controller，不依赖 ZooKeeper。
- Java：OpenJDK 17+；当前主机使用 OpenJDK 21 运行。
- 客户端监听：`127.0.0.1:9092`。
- 控制器监听：`127.0.0.1:9093`。
- 仅用于课程、本地联调和 staging 前置验证，不是高可用部署。

## 2. 路径

| 内容 | 路径 |
| --- | --- |
| Kafka 安装目录 | `/opt/kafka_2.13-4.3.2` |
| 稳定软链接 | `/opt/kafka` |
| 主配置 | `/etc/kafka/kafka.properties` |
| KRaft metadata | `/data/crypto-exchange-data/kafka/metadata` |
| Topic 数据 | `/data/crypto-exchange-data/kafka/data` |
| Kafka 日志与 GC 日志 | `/data/crypto-exchange-data/logs/kafka/` |
| 应用环境文件 | `/etc/crypto-exchange/kafka.env` |
| systemd 服务 | `/etc/systemd/system/crypto-exchange-kafka.service` |
| log4j2 配置 | `/opt/kafka/config/log4j2.yaml` |

仓库内配置：

- `deploy/kafka/kafka.properties`
- `deploy/kafka/kafka.env.example`
- `deploy/kafka/topics.sh`
- `deploy/systemd/crypto-exchange-kafka.service`

## 3. 安装

下载官方发行包并校验 SHA-512：

```sh
curl -fL https://downloads.apache.org/kafka/4.3.2/kafka_2.13-4.3.2.tgz \
  -o /tmp/kafka_2.13-4.3.2.tgz

curl -fsSL https://downloads.apache.org/kafka/4.3.2/kafka_2.13-4.3.2.tgz.sha512 \
  -o /tmp/kafka_2.13-4.3.2.tgz.sha512

openssl dgst -sha512 /tmp/kafka_2.13-4.3.2.tgz
```

校验值必须与 `.sha512` 文件一致。随后安装：

```sh
sudo tar -xzf /tmp/kafka_2.13-4.3.2.tgz -C /opt
sudo ln -s /opt/kafka_2.13-4.3.2 /opt/kafka

sudo groupadd --system kafka
sudo useradd --system \
  --gid kafka \
  --home-dir /data/crypto-exchange-data/kafka \
  --shell /usr/sbin/nologin \
  kafka

sudo install -d -m 0750 -o kafka -g kafka \
  /data/crypto-exchange-data/kafka \
  /data/crypto-exchange-data/kafka/data \
  /data/crypto-exchange-data/kafka/metadata \
  /data/crypto-exchange-data/logs/kafka

sudo install -d -m 0755 /etc/kafka
sudo install -m 0644 deploy/kafka/kafka.properties /etc/kafka/kafka.properties
sudo install -m 0644 \
  deploy/systemd/crypto-exchange-kafka.service \
  /etc/systemd/system/crypto-exchange-kafka.service
```

服务使用固定 1 GiB JVM heap、G1 GC 和 `LOG_DIR=/data/crypto-exchange-data/logs/kafka`。Kafka 自身的
`log4j2.yaml` 继续使用发行包默认配置。

## 4. KRaft 初始化

只在首次安装时执行。格式化会写入 metadata 和 data 目录：

```sh
cluster_id="$(sudo -u kafka /opt/kafka/bin/kafka-storage.sh random-uuid)"
sudo -u kafka /opt/kafka/bin/kafka-storage.sh format \
  -t "$cluster_id" \
  -c /etc/kafka/kafka.properties
```

启动：

```sh
sudo systemctl daemon-reload
sudo systemctl enable --now crypto-exchange-kafka
sudo systemctl status crypto-exchange-kafka --no-pager
```

验证端口：

```sh
ss -ltnp | grep -E ':(9092|9093)\b'
```

## 5. 应用环境文件

```sh
sudo install -m 0644 \
  deploy/kafka/kafka.env.example \
  /etc/crypto-exchange/kafka.env
```

`/etc/crypto-exchange/kafka.env` 当前内容：

```sh
KAFKA_BROKERS=127.0.0.1:9092
KAFKA_TRADE_TOPIC=trade-events
KAFKA_CLICKHOUSE_GROUP=trade-events-clickhouse-v1
KAFKA_MYSQL_GROUP=trade-events-mysql-v1
KAFKA_CLICKHOUSE_DLQ=trade-events.clickhouse.dlq
KAFKA_MYSQL_DLQ=trade-events.mysql.dlq
KAFKA_LAG_WARN=1000
KAFKA_LAG_CRITICAL=10000
KAFKA_LAG_POLL_INTERVAL=5s
KAFKA_CONSUMER_MAX_BYTES=1048576
KAFKA_CONSUMER_BATCH_SIZE=1000
KAFKA_CONSUMER_BATCH_WAIT=500ms
KAFKA_CONSUMER_MAX_RETRIES=10
KAFKA_CONSUMER_RETRY_BACKOFF=250ms
```

## 6. Topic 和 Consumer Group

执行：

```sh
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 deploy/kafka/topics.sh
```

| Topic | 分区 | 副本 | 保留 | 用途 |
| --- | ---: | ---: | ---: | --- |
| `trade-events` | 12 | 1 | 7 天 | 主成交事件流 |
| `trade-events.clickhouse.dlq` | 6 | 1 | 14 天 | ClickHouse 写入毒消息 |
| `trade-events.mysql.dlq` | 6 | 1 | 14 天 | MySQL 写入毒消息 |

所有 topic：

- `cleanup.policy=delete`
- `min.insync.replicas=1`
- 禁止 broker 自动创建 topic

独立 Consumer Group：

| Consumer Group | 输入 | 输出 |
| --- | --- | --- |
| `trade-events-clickhouse-v1` | `trade-events` | `market_trades` |
| `trade-events-mysql-v1` | `trade-events` | `user_trades` |

两个 group 消费同一主题但 offset 完全独立。MySQL 阻塞不会阻止 ClickHouse 继续
消费，反之亦然。

## 7. 检查

```sh
/opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --describe \
  --topic trade-events

/opt/kafka/bin/kafka-configs.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --describe \
  --entity-type topics \
  --entity-name trade-events

/opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --describe \
  --group trade-events-mysql-v1
```

主主题配置必须包含：

```text
cleanup.policy=delete
retention.ms=604800000
min.insync.replicas=1
```

## 8. DLQ 重放

先修复根因，再重放。由于两个目标存储都按 `trade_id` 幂等，可以安全地重复回放
整个 DLQ：

```sh
/opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --topic trade-events.mysql.dlq \
  --from-beginning \
  --timeout-ms 5000 \
  --property print.value=true \
  --property print.key=false |
/opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --topic trade-events
```

ClickHouse DLQ 使用相同命令，只替换 `--topic`。重放前应确认原消息 value 仍为
当前 schema 支持的 JSON。

## 9. 安全和 HA 限制

当前 PLAINTEXT 仅绑定 loopback，依赖主机边界保护。生产环境必须增加：

- SASL/TLS 或 mTLS。
- 至少 3 个 broker/controller。
- replication factor 3 和 `min.insync.replicas=2`。
- ACL，限制 producer 和目标 consumer group。
- 独立磁盘和跨故障域副本。

Kubernetes 阶段建议使用 Strimzi 或 Kafka Operator 管理 StatefulSet、PVC、
KRaft quorum 和 topic CRD，不直接复用当前 systemd 单机文件。
