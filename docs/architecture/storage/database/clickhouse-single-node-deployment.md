# ClickHouse 单机非容器部署

## 1. 部署范围

- 部署方式：Ubuntu 20.04 原生 `.deb` 安装，systemd 管理，不使用容器。
- 节点角色：单机、无副本，用于课程项目和后续 staging 压测。
- 服务监听：`127.0.0.1:8123`（HTTP）和 `127.0.0.1:9000`（native TCP）。
- 数据库：`crypto_exchange`。
- 应用账号：`crypto_exchange`，仅允许本机 IPv4/IPv6 loopback。
- 当前只存 `market_trades` 公共市场成交；用户私有成交仍在 MySQL。
- 本单机部署不提供高可用。生产环境和 Kubernetes 阶段必须改为 Keeper 加多副本。

## 2. 路径

| 内容 | 路径 |
| --- | --- |
| 主配置 | `/etc/clickhouse-server/config.xml` |
| 项目服务配置 | `/etc/clickhouse-server/config.d/99-crypto-exchange.xml` |
| 应用用户配置 | `/etc/clickhouse-server/users.d/99-crypto-exchange.xml` |
| 数据目录 | `/data/crypto-exchange-data/clickhouse/` |
| 服务和查询日志 | `/data/crypto-exchange-data/logs/clickhouse/clickhouse-server.log` |
| 错误日志 | `/data/crypto-exchange-data/logs/clickhouse/clickhouse-server.err.log` |
| PID 文件 | `/var/run/clickhouse-server/clickhouse-server.pid` |
| 应用环境文件 | `/etc/crypto-exchange/clickhouse.env` |
| systemd 服务 | `/usr/lib/systemd/system/clickhouse-server.service` |

仓库内配置：

- `deploy/clickhouse/config.d/99-crypto-exchange.xml`
- `deploy/clickhouse/users.d/99-crypto-exchange.xml.template`
- `deploy/clickhouse/schema/001_market_trades.sql`
- `deploy/clickhouse/apply-schema.sh`
- `deploy/clickhouse/render-user-config.sh`
- `deploy/clickhouse/verify-schema.sql`

## 3. 安装

使用 ClickHouse 官方 apt 仓库，不使用 Ubuntu 自带的旧版包：

```sh
sudo apt-get update
sudo apt-get install -y ca-certificates curl gnupg
sudo install -d -m 0755 /etc/apt/keyrings

curl -fsSL https://packages.clickhouse.com/rpm/lts/repodata/repomd.xml.key |
  sudo gpg --dearmor --yes -o /etc/apt/keyrings/clickhouse-keyring.gpg

echo "deb [signed-by=/etc/apt/keyrings/clickhouse-keyring.gpg] https://packages.clickhouse.com/deb stable main" |
  sudo tee /etc/apt/sources.list.d/clickhouse.list

sudo apt-get update
sudo apt-get install -y \
  clickhouse-common-static=24.8.14.39 \
  clickhouse-client=24.8.14.39 \
  clickhouse-server=24.8.14.39

sudo apt-mark hold clickhouse-common-static clickhouse-client clickhouse-server
```

固定版本的原因：参考机器是 QEMU Virtual CPU，缺少新版 ClickHouse 构建要求的
额外指令集，最新稳定包在 post-install 阶段会触发 `Illegal instruction`。
`24.8.14.39` 已在本机验证可用，三个包必须保持同一版本。

安装时保留本地配置。安装完成后把项目配置安装到配置片段目录：

```sh
sudo install -m 0644 deploy/clickhouse/config.d/99-crypto-exchange.xml \
  /etc/clickhouse-server/config.d/99-crypto-exchange.xml
```

服务配置的关键参数：

- `listen_host` 只绑定 loopback。
- `max_server_memory_usage=8 GiB`，为同机 MySQL、Go 服务和页缓存留出内存。
- `mark_cache_size=1 GiB`，避免标记缓存无界增长。
- `uncompressed_cache_size=0`，由操作系统页缓存承担未压缩块缓存。
- `max_concurrent_queries=200`，防止单机查询无限堆积。
- `background_pool_size=16`，确保默认的 mutation 并发空闲项阈值有足够预算。
- `timezone=UTC`，保证不带时区的时间字面量与 MySQL/应用侧时间语义一致。

本次机器的 QEMU CPU 不支持最新版 ClickHouse 的指令集基线。已验证
`24.8.14.39` LTS 可运行，应将 server/client/common-static 三个包固定在同一版本，
避免 apt 自动升级到无法启动的新主版本。

## 4. 应用账号与环境文件

生成随机密码：

```sh
CLICKHOUSE_PASSWORD="$(openssl rand -base64 36)"
printf '%s\n' "$CLICKHOUSE_PASSWORD"
```

创建仅当前用户可读的环境文件：

```sh
sudo install -d -m 0750 -o root -g crypto-exchange /etc/crypto-exchange
sudo install -m 0640 -o root -g crypto-exchange /dev/null \
  /etc/crypto-exchange/clickhouse.env
```

`/etc/crypto-exchange/clickhouse.env` 格式：

```sh
CLICKHOUSE_HOST=127.0.0.1
CLICKHOUSE_HTTP_PORT=8123
CLICKHOUSE_TCP_PORT=9000
CLICKHOUSE_DATABASE=crypto_exchange
CLICKHOUSE_USER=crypto_exchange
CLICKHOUSE_PASSWORD='<random-password>'
```

渲染用户配置。密码只以 SHA-256 摘要写入 ClickHouse 配置，明文只保存在本地
`0640 root:crypto-exchange` 环境文件：

```sh
set -a
source /etc/crypto-exchange/clickhouse.env
set +a

deploy/clickhouse/render-user-config.sh /tmp/99-crypto-exchange.xml
sudo install -m 0640 -o root -g clickhouse \
  /tmp/99-crypto-exchange.xml \
  /etc/clickhouse-server/users.d/99-crypto-exchange.xml
rm -f /tmp/99-crypto-exchange.xml
```

重启并检查：

```sh
sudo systemctl enable --now clickhouse-server
sudo systemctl restart clickhouse-server
sudo systemctl status clickhouse-server --no-pager
```

## 5. 建库建表

环境文件是脚本默认读取的配置：

```sh
cd /path/to/crypto-exchange
deploy/clickhouse/apply-schema.sh
```

等价 SQL 文件：

```text
deploy/clickhouse/schema/001_market_trades.sql
```

`market_trades` 使用：

- `ReplacingMergeTree`，按同一排序键最终去重。
- `toYYYYMM(created_at)` 物理分区。全市场 replay 单批可包含数千个 symbol，
  不能按 `(symbol, month)` 分区，否则会触发 ClickHouse 单批 100 partitions 上限。
- `(symbol, created_at)` 稀疏主键和 `(symbol, created_at, trade_id)` 排序键。
- 24 个月 TTL，课程阶段可按数据规模调整。

验证：

```sh
set -a
source /etc/crypto-exchange/clickhouse.env
set +a

clickhouse-client \
  --host "$CLICKHOUSE_HOST" \
  --port "$CLICKHOUSE_TCP_PORT" \
  --user "$CLICKHOUSE_USER" \
  --password "$CLICKHOUSE_PASSWORD" \
  --multiquery < deploy/clickhouse/verify-schema.sql
```

## 6. 冒烟写入

```sql
INSERT INTO crypto_exchange.market_trades (
    trade_id,
    symbol,
    price_ticks,
    qty_lots,
    quote_units,
    price_scale,
    qty_scale,
    quote_scale,
    scale_version,
    maker_order_id,
    taker_order_id,
    aggressor_side,
    created_at
) VALUES (
    9001,
    'BTCUSDT',
    10000012500000,
    50000000,
    50000062500,
    8,
    8,
    6,
    1,
    8002,
    8001,
    'BUY',
    '2026-12-02 00:00:00.123456'
);

SELECT
    trade_id,
    symbol,
    price_ticks,
    qty_lots,
    quote_units,
    price_scale,
    qty_scale,
    quote_scale,
    scale_version,
    aggressor_side,
    created_at
FROM crypto_exchange.market_trades
WHERE symbol = 'BTCUSDT'
  AND created_at >= '2026-12-01 00:00:00'
  AND created_at < '2026-12-03 00:00:00'
  AND trade_id = 9001;
```

## 7. 资源与日志检查

```sh
sudo systemctl show clickhouse-server \
  -p MemoryCurrent \
  -p MemoryPeak \
  -p CPUUsageNSec

sudo tail -n 100 /data/crypto-exchange-data/logs/clickhouse/clickhouse-server.err.log
sudo tail -n 100 /data/crypto-exchange-data/logs/clickhouse/clickhouse-server.log
```

检查后台合并和 part 数量：

```sql
SELECT
    table,
    count() AS active_parts,
    sum(rows) AS rows,
    formatReadableSize(sum(bytes_on_disk)) AS disk
FROM system.parts
WHERE database = 'crypto_exchange'
  AND table = 'market_trades'
  AND active
GROUP BY table;
```

单机部署仍存在磁盘故障和节点故障单点。备份、Keeper 和副本将在 staging /
Kubernetes 阶段补齐。

本次安装、Schema、200,000 行压测、资源数据和已知问题记录在：

```text
docs/testing/2026-12-02-trade-events/
```
