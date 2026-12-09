# Projection Backpressure and Sharded Full Persistence

日期：2026-12-09

工作树：

```text
/home/halllo-max/.codex/worktrees/multi-symbol-nasdaq/crypto-exchange
```

## 变更范围

- `Reserve` / `ReserveBatch` 保留投影滞后准入；
- 解冻、结算、账户初始化和充值不再经过投影背压；
- projection wake 从单令牌 channel 改为广播 channel；
- projection 默认事务记录数从 128 降为 32；
- 连续同时间戳 `ReserveBatch` / `ReleaseReservations` 在 MySQL 事务内合并；
- replay 全局淘汰命令受 `maxBatchCommands` 限制；
- replay `cancelAll` 使用 `batchSize` 与 `maxBatchCommands` 的较小值切块；
- 删除 `EXCHANGE_LIGHTWEIGHT_MARKETS` 运行分支；
- Router、Outbox、Clearing、Kafka Dispatcher 和 Snapshot 按固定 shard 复用；
- command WAL 恢复改为 shard Bundle 恢复 + 单趟 WAL 回放。

## 大市场集启动

```text
markets                    12056
persistence shards            32
startup + close            0.83s
goroutines after start     12254
heap alloc                328.8 MiB
heap sys                  337.5 MiB
```

goroutine 主要来自当前仍保留的 per-market Sequencer worker。持久化 side 已从
O(M) 收敛到 O(S)。

完整日志：

```text
large-runtime.log
```

## 自动化验证

```text
go test -count=1 ./...         PASS
go test -race -count=1 ./...   PASS
go vet ./...                   PASS
```

日志：

```text
go-test.log
go-test-race.log
go-vet.log
```

MySQL integration：

```text
go test -tags integration -count=1 ./internal/storage/mysql

ok ... 49.555s
```

日志：

```text
mysql-integration.log
```

## 覆盖的不变量

- 12,056 市场、32 shard 可启动并关闭；
- 同市场事件固定进入同一 shard；
- MPSC ingress 支持多市场并发发布、单 Router 消费；
- shard Outbox 广播唤醒多个消费者；
- shard Bundle 快照可在重启后恢复订单簿；
- 同步清算模式下 PrivateData trade 先投影，余额随后发布；
- 投影推进可同时唤醒全部等待者；
- replay 淘汰不会生成超过单批命令上限的 batch。

## 单轮运行快检

```text
run:
/var/lib/crypto-exchange/nasdaq-multisymbol-soak/runs/20261209T133742Z

database:
crypto_exchange_sharded_20261209T133358Z

replay loop                 false
persistence shards          32
submission p50              1.31 ms（4.5 分钟窗口）
submission p99              238.47 ms（4.5 分钟窗口）
replay errors               0
projection lag              1415（快速拒绝生效）
outbox backlog              0
kafka cursor lag            0
failed account batches      0
```

Kafka/MySQL/ClickHouse 侧已开始正常写入，运行早期 Kafka trade 与 ClickHouse
`market_trades` 行数一致。
