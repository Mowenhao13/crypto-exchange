## 数据库使用准则

1. 数据库不在撮合的主路径上。撮合核心产生成交回报（Trade Events）后，通过异步队列（如 Go Channel、Kafka 或内存 RingBuffer）批量写入数据库

2. 核心撮合引擎不用GORM，外围业务和异步清算层可能会用 GORM

3. 异步清算与账单持久化层通常不用gorm，改用原生 SQL 或轻量级 SQL Builder（如 sqlx）清算服务通常会将成百上千条成交记录进行批量插入（Batch Insert）

## 成交事件存储拆分

成交事件拆为两张表，避免公共行情数据和用户私有流水互相放大索引：

| 表 | 数据库 | 职责 |
| --- | --- | --- |
| `market_trades` | ClickHouse | 公共市场成交、K 线聚合和大数据查询 |
| `user_trades` | MySQL | 用户成交明细、订单详情和历史流水 |

两张表通过全局唯一 `trade_id` 做逻辑关联。MySQL 不保存全量公共成交，
ClickHouse 不承担用户维度的高频点查。

成交事件通过 Kafka `trade-events` 异步分发，两个独立消费组分别写入
ClickHouse 和 MySQL。下游失败使用有界重试与独立 DLQ，消费者 lag 每 5 秒检查
并按阈值告警。

详细设计见：

- `docs/architecture/storage/database/trade-events-design.md`
- `docs/architecture/storage/database/clickhouse-single-node-deployment.md`
- `docs/architecture/messaging/trade-event-pipeline.md`
- `docs/architecture/messaging/kafka-single-node-deployment.md`
