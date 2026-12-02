# 成交存储 2000 万 / 5000 万行压测 - 2026-12-02

## 1. 范围

- 分支：`feat/trade-storage-scale-benchmark`
- 基础提交：`a823bad`
- MySQL：8.0.46，InnoDB，本地单机。
- ClickHouse：24.8.14.39 LTS，本地单机。
- CPU：QEMU Virtual CPU，32 vCPU。
- 内存：62 GiB；MySQL buffer pool 40 GiB。
- 数据规模：20,000,000 行、50,000,000 行。
- 相同数据分布、查询条件、4 并发查询客户端。

本测试回答两个问题：

1. MySQL 覆盖索引在 2000 万/5000 万行时是否仍能承担公共行情聚合。
2. ClickHouse 在相同行数和查询下，存储、写入和聚合优势有多大。

## 2. 数据与查询

每条数据包含：

- 全局递增 `trade_id`。
- `BTCUSDT` / `ETHUSDT` 交替。
- 价格约 100000，数量 1。
- maker/taker order ID。
- 主动方向交替。
- 时间按 90 天循环分布在 2026-01-01 至 2026-03-31。

聚合查询：

```sql
SELECT COUNT(*), SUM(quote_qty)
FROM market_trades
WHERE symbol = 'BTCUSDT'
  AND created_at >= '2026-01-01 00:00:00'
  AND created_at < '2026-03-01 00:00:00';
```

点查：

```sql
SELECT trade_id, price, qty
FROM market_trades
WHERE symbol = 'BTCUSDT'
  AND created_at >= '2026-01-01 00:00:00'
  AND created_at < '2026-06-01 00:00:00'
  AND trade_id = <最后一条成交>;
```

MySQL 使用：

- `trade_id` 聚簇主键。
- `(symbol, created_at, trade_id, quote_qty)` 覆盖索引。

ClickHouse 使用生产表结构：

- `ReplacingMergeTree`。
- `(symbol, toYYYYMM(created_at))` 分区。
- `(symbol, created_at)` 稀疏主键。
- `(symbol, created_at, trade_id)` 排序键。

## 3. 结果总览

| 规模 | 存储 | 数据装载 | 覆盖索引构建 | 数据/索引占用 | 聚合平均耗时 | 聚合 QPS | 点查平均耗时 | 点查 QPS |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 20M | ClickHouse | 17.636 s | 0 | 52.61 MiB | 52.4 ms | 21.620 | 12.4 ms | 97.362 |
| 20M | MySQL | 320 s | 215 s | 3383.98 MiB | 1836.26 ms | 0.545 | 0.1276 ms | 7836.32 |
| 50M | ClickHouse | 45.684 s | 0 | 122.76 MiB | 105.6 ms | 15.681 | 23.25 ms | 76.281 |
| 50M | MySQL | 740 s | 510 s | 8458.00 MiB | 4240.24 ms | 0.236 | 0.1482 ms | 6748.14 |

说明：

- ClickHouse 聚合平均耗时来自 `system.query_log`。
- MySQL 聚合/点查耗时来自 Go Benchmark 的 `ns/op`。
- QPS 使用相同的 4 并发查询口径。
- MySQL 索引构建与数据装载分开记录。
- ClickHouse 未执行 `OPTIMIZE FINAL`，避免用人工全量合并美化查询或磁盘数据。

## 4. 关键差距

### 聚合

- 20M：ClickHouse 聚合平均耗时比 MySQL 覆盖索引快约 `35.0x`。
- 50M：差距扩大到约 `40.2x`。
- MySQL 50M 单次聚合约 4.24 秒，4 并发只有约 `0.236 QPS`。
- ClickHouse 50M 聚合读取约 1696 万行、424 MB，平均约 105.6 ms。

MySQL 虽然使用了完全覆盖查询的索引，但扫描千万级 B-Tree 记录仍需大量 CPU
和索引页访问。ClickHouse 的列裁剪、压缩和分区/向量化扫描明显适合这类聚合。

### 点查

- MySQL 点查仍具有明显优势。
- 50M 时 MySQL 约 `0.148 ms`，ClickHouse 约 `23.25 ms`。
- ClickHouse 点查会读取约 3.8 万行 granule 数据；布隆过滤器只能减少扫描，
  不能把 OLAP 点查变成主键定位。

### 存储

- 20M：MySQL 占用大约是 ClickHouse 的 `64.3x`。
- 50M：差距扩大到 `68.9x`。
- MySQL 50M 数据约 5838 MiB，覆盖索引约 2620 MiB，合计 8458 MiB。
- ClickHouse 50M 落盘约 122.76 MiB。

### 写入

- ClickHouse 50M 插入 45.684 秒。
- MySQL 50M 数据装载 740 秒，覆盖索引构建 510 秒，合计 1250 秒。
- 该写入对比不是纯引擎写入对比：MySQL 分 50 个百万批，开启 binlog，并在装载后
  构建辅助索引；ClickHouse 使用单条 `INSERT SELECT`。
- 即使考虑上述差异，MySQL 的 binlog、二级索引和页维护成本仍然非常明显。

## 5. 扫描与资源指标

### ClickHouse

| 规模 | 活跃 parts | 聚合读取行数 | 聚合读取字节 | 点查读取行数 | 点查读取字节 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 20M | 20 | 7,321,600 | 183,040,000 | 24,111 | 657,151 |
| 50M | 18 | 16,964,800 | 424,120,000 | 37,888 | 807,936 |

ClickHouse 服务：

- 20M 测试后 `MemoryCurrent` 约 2.66 GiB，`MemoryPeak` 约 2.82 GiB。
- 50M 测试后、清空前 `MemoryCurrent` 约 3.36 GiB，`MemoryPeak` 约 3.74 GiB。
- 50M 聚合查询平均内存约 0.39 MiB，点查约 2.55 MiB。
- 测试结束清空表后服务回落到约 640 MiB。

### MySQL

- 20M 客户端 Benchmark RSS：约 128 MiB。
- 50M 客户端 Benchmark RSS：约 128 MiB。
- MySQL 服务 50M 索引构建后 `MemoryCurrent` 约 22.3 GiB。
- MySQL 服务 `MemoryPeak` 约 29.8 GiB，未超过 40 GiB buffer pool。
- 50M 完成后磁盘总使用从约 104 GiB 增至 110 GiB。基准表已删除，剩余增长主要
  来自 binlog、undo/redo 和已分配的 InnoDB 文件空间。

### 扩展曲线

数据从 20M 增至 50M，即 `2.5x`：

- ClickHouse 聚合耗时增至 `2.02x`，接近线性。
- MySQL 聚合耗时增至 `2.31x`。
- MySQL 点查耗时从 0.1276 ms 增至 0.1482 ms，主键定位对规模不敏感。
- ClickHouse 点查耗时从 12.4 ms 增至 23.25 ms，主要随 granule 读取和缓存状态变化。

## 6. 结论

- 公共市场成交长期存储和 K 线聚合继续使用 ClickHouse。
- 用户订单详情继续使用 MySQL 的 `user_id + order_id` 精确索引。
- 不应为了统一存储把公共全量行情搬回 MySQL。
- 若未来需要同时支持大规模行情和点查，应保持“双表拆分 + 异步双消费组”的结构。
- ClickHouse 点查应始终带上已有 `symbol` 和时间范围，不能只依赖 `trade_id`。
- MySQL 50M 覆盖索引聚合已经低于 1 QPS，不适合在线市场多维聚合。

## 7. 测试局限

- 单机、热缓存、固定查询、固定数据分布，不代表生产混合负载。
- ClickHouse parts 尚未完全后台合并，长时间稳定后磁盘可能更小、聚合可能更快。
- MySQL 自动统计的 `table_rows` 是估算值：
  - 20M 显示约 19.35M。
  - 50M 显示约 49.63M。
- 没有测试副本、网络、Kafka 积压、并发写入和查询混合影响。
- 没有执行 MySQL 冷缓存重启测试。
- 本测试不能作为容量规划的唯一依据，只能用于确定技术选型和后续 staging 压测方向。

## 8. 复现

```sh
set -a
source /etc/crypto-exchange/mysql.env
source /etc/crypto-exchange/clickhouse.env
set +a
cd source/backend-final

ROWS=20000000 make bench-mysql-market
ROWS=20000000 make bench-clickhouse-market

ROWS=50000000 make bench-mysql-market
ROWS=50000000 make bench-clickhouse-market
```

MySQL 可用环境变量：

```sh
MARKET_BENCHMARK_ROWS=50000000
MARKET_BENCHMARK_CHUNK_ROWS=1000000
MARKET_BENCHMARK_TIMEOUT=6h
```

ClickHouse 脚本默认清空基准数据；`KEEP_BENCHMARK_DATA=1` 可保留。

## 9. 日志

- `environment.log`
- `clickhouse-20m.log`
- `clickhouse-20m.time.log`
- `clickhouse-50m.log`
- `clickhouse-50m.time.log`
- `mysql-20m.log`
- `mysql-20m.time.log`
- `mysql-50m.log`
- `mysql-50m.time.log`
- `services-after.log`
- `mysql-status-after.log`
- `disk-after.log`
- `race-tests.log`
- `race-tests.time.log`
- `go-vet.log`
- `go-vet.time.log`
- `build.log`
- `build.time.log`
- `static-checks.log`
