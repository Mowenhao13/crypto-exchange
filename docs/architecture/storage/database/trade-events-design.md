# 成交事件双表设计

## 1. 目标与边界

成交事件拆成两张表，避免把全网行情数据、用户私有流水和用户维度索引挤在
同一张表中：

| 表 | 存储 | 作用 | 主要访问模式 |
| --- | --- | --- | --- |
| `market_trades` | ClickHouse | 公共市场成交事实 | 按交易对、时间聚合 K 线，查询市场成交 |
| `user_trades` | MySQL | 用户成交明细 | 按 `user_id + order_id` 查询订单成交 |

两张表只通过全局唯一的 `trade_id` 关联。跨数据库不建立物理外键。

DDL：

- `deploy/clickhouse/schema/001_market_trades.sql`
- `source/backend-final/internal/storage/mysql/migrations/004_trade_events.sql`
- `source/backend-final/internal/storage/mysql/migrations/008_fixed_point_trade_columns.sql`

## 2. 数据模型

### `market_trades`

公共事实表包含：

- `trade_id`：全局唯一成交 ID。
- `symbol`：规范化的交易对，例如 `BTCUSDT`。
- `price_ticks`、`qty_lots`、`quote_units`：整数成交价格、基础币数量和计价币总额。
- `price_scale`、`qty_scale`、`quote_scale`、`scale_version`：解释整数刻度的元数据。
- `maker_order_id`、`taker_order_id`：双方订单 ID。
- `aggressor_side`：`BUY` 或 `SELL`。
- `created_at`：UTC 成交时间，精度为微秒。

ClickHouse `MergeTree` 的排序键同时承担去重键和稀疏主键的作用：

- 分区键：`(symbol, toYYYYMM(created_at))`。每个交易对按月形成物理分区。
- 稀疏主键：`(symbol, created_at)`。控制主键索引体积。
- 排序键：`(symbol, created_at, trade_id)`。支持交易对时间范围扫描，并让同一
  `trade_id` 的重复投递最终由 `ReplacingMergeTree` 合并。
- `trade_id` 布隆过滤器只用于少量按成交 ID 的点查，不替代按时间扫描。

ClickHouse 不提供关系数据库意义上的唯一约束。`trade_id` 的全局唯一性必须由
上游成交回报或分布式发号器保证。`ReplacingMergeTree` 只提供最终去重，读取端
在异步合并尚未完成时仍需接受同一 `trade_id` 的重复行；需要强实时唯一结果时
使用 `FINAL` 或按 `trade_id` 聚合。重试必须复用原始 `created_at`，因为该字段
参与排序键；时间变化会形成新的去重键。

### `user_trades`

用户表保存每笔成交在两个用户侧的明细，因此一笔公共成交通常对应两行用户成交，
自成交场景也可能出现同一 `user_id` 的两行不同 `order_id`。

- `id`：明细自增主键。
- `user_id`：用户维度分片键和核心查询前缀。
- `trade_id`：关联 ClickHouse 公共成交的逻辑外键。
- `order_id`：用户订单 ID。
- `side`、`role`：用户方向及 `MAKER` / `TAKER` 角色。
- `price_ticks`、`qty_lots`、`quote_units`：整数成交快照，避免订单详情查询
  依赖远端 OLAP 库；scale 元数据随行保存。
- `fee`、`fee_asset`：手续费金额与币种。当前阶段手续费固定为 `0`，
  `fee_asset` 默认空字符串；未来启用收费时直接写入实际值，不需要改表。
- `created_at`：UTC Unix 微秒。

唯一键 `(user_id, trade_id, order_id)` 保证同一用户订单不会重复记录同一笔成交。核心索引：

- `(user_id, order_id, id)`：订单详情查询始终定位到单用户、单订单范围，并按
  成交先后返回。
- `(user_id, created_at, id)`：支持用户维度的通用历史流水查询。
- `(trade_id)`：供跨库对账按公共成交 ID 聚合 Maker/Taker 两行。

不在 MySQL 中创建 `market_trades`，也不在 `user_trades` 上维护以 `symbol` 为
前缀的大范围索引。市场聚合由 ClickHouse 承担，关系库只保留用户查询需要的索引。

## 3. 订单与成交关系

一张订单可以部分成交多次，因此：

```text
orders 1 ---- N user_trades
market_trades 1 ---- N user_trades
```

订单详情查询：

```sql
SELECT
    trade_id,
    order_id,
    symbol,
    side,
    role,
    price_ticks,
    qty_lots,
    quote_units,
    price_scale,
    qty_scale,
    quote_scale,
    scale_version,
    fee,
    fee_asset,
    created_at
FROM user_trades
WHERE user_id = ?
  AND order_id = ?
ORDER BY id;
```

随后按 `trade_id` 回查 ClickHouse。回查时同时使用用户明细中已经保存的
`symbol` 和 `created_at` 缩小分区与时间范围：

```sql
SELECT
    trade_id,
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
FROM crypto_exchange.market_trades
WHERE symbol = ?
  AND created_at >= ?
  AND created_at < ?
  AND trade_id = ?;
```

`user_trades` 已保存成交价格与时间，因此远端 ClickHouse 暂时不可用时，用户订单
详情仍能显示本地成交明细；公共成交表主要用于市场行情、审计和跨用户成交关系。

## 4. 写入与一致性

数据库不在撮合热路径上。当前链路：

```text
matching core
  -> immutable trade event
  -> local WAL / outbox (durable queue)
  -> Dispatcher local queue (bounded memory queue)
  -> Kafka trade-events
       -> group trade-events-clickhouse-v1
            -> 500ms / 1000-event micro-batch
            -> ClickHouse market_trades
       -> group trade-events-mysql-v1
            -> one event expands to Maker + Taker
            -> route by user_id
            -> MySQL user_trades
```

当前不使用跨库事务。本地 outbox 和 Kafka 都提供至少一次投递，存储层提供幂等：

- MySQL 使用 `(user_id, trade_id, order_id)` 唯一键和 `ON DUPLICATE KEY` 处理重复投递。
- ClickHouse 使用 `ReplacingMergeTree` 最终收敛重复行。
- Dispatcher 只有在 Kafka 确认写入后才推进本地 outbox cursor。
- 两个 Kafka Consumer Group 各自维护 offset，互不阻塞。
- Consumer 只有在目标库写入成功，或毒消息成功写入 DLQ 后才提交 offset。
- MySQL 失败时最多有界重试，仍失败后进入 `trade-events.mysql.dlq`。
- ClickHouse 失败时最多有界重试，仍失败后进入 `trade-events.clickhouse.dlq`。

完整消息链路和 Kafka 配置见：

- `docs/architecture/messaging/trade-event-pipeline.md`
- `docs/architecture/messaging/kafka-single-node-deployment.md`

### `trade_id` 生成

当前选择独立 Snowflake 序列，而不是把 `symbol_id` 或撮合线程 ID 编入成交 ID：

```text
1 bit  sign = 0
41 bit 毫秒时间戳
10 bit 稳定 node/worker ID
12 bit 单毫秒序列
```

原因：

- `symbol` 是可变化的业务属性，不应与全局 ID 身份绑定。
- 交易对迁移、分片扩容和主备切换后，symbol/shard 编码需要额外 epoch 才能避免重复。
- 稳定 node ID 天然支持多个撮合实例，K8s 阶段可由 StatefulSet 序号或配置中心注入。
- 订单号与成交号属于两个 ID 命名空间，不需要在正常业务比较中互斥。

约束：

- `trade_id` 在撮合或定序阶段生成一次，并进入不可变成交事件。
- outbox 重试、用户明细复制和 ClickHouse 重放都只能复用原 ID。
- 每毫秒单节点最多 4096 个成交 ID；达到上限时等待下一毫秒，不能回绕覆盖。
- 服务必须检测时钟回拨。生产阶段还应持久化发号高水位或使用集中 ID 服务。

## 5. 扩展方向

`user_trades` 后续按 `user_id` 做应用层分库分表。分片路由必须发生在查询入口，
确保订单详情只访问一个用户分片。当前不直接使用 MySQL HASH PARTITION，因为
自增主键、唯一键和跨分片运维会限制后续迁移自由度。

ClickHouse 扩展到多副本时，将本地 `ReplacingMergeTree` 替换为
`ReplicatedReplacingMergeTree`，配合 ClickHouse Keeper 管理复制元数据。Kubernetes
部署应使用 StatefulSet 和持久卷，不能沿用本地 systemd 单机路径。
