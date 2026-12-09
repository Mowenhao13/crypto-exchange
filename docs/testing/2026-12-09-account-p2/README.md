# P2 Durable In-Memory Account 压测记录

## 运行

```text
run directory:
/var/lib/crypto-exchange/nasdaq-multisymbol-soak/runs/20261208T183653Z

database:
crypto_exchange_p2_final8

build:
cdadd6d+p2-final-20261209
```

Exchange、ITCH replay、observer 和 monitoring 均处于 `active/running`。
replay 使用 `80000x`，account durable 和 projection 均已启用。

## 5 分钟稳态

```text
sequencer accepted       3707.8 cmd/s
ITCH commands            3680.1 cmd/s
batch p50                   0.0299 s
batch p95                   0.5329 s
batch p99                   0.9555 s
>10 s overflow ratio        0

account durable index      112542
account projection index   111517
account projection lag      1025
account queue depth            0
sequencer in-flight            0
projection errors              0
failed account batches         0
itch errors                    0
```

运行 5 分钟时：

```text
user_assets                 12057
account_reservations        89822
ledger_entries             1195176
negative user_assets             0
frozen/reservation mismatch      0
account WAL                   113.7 MB
Exchange RSS                  1.63 GB
replay RSS                    145 MB
```

WAL 在首个 30 分钟 snapshot 前会持续增长，snapshot barrier 会等待 projection
追平后截断旧 segment。

## Projection 优化

串行 projection 基线：

```text
accepted       1414.0 cmd/s
batch p99         2.47 s
projection lag    8202
```

多 WAL mutation 批量 projection：

```text
accepted       3707.8 cmd/s
batch p99         0.955 s
projection lag    1025
```

实现一次读取最多 128 条 WAL record，在一个 MySQL transaction 中按序应用。
普通 mutation 不做 savepoint；`SettleTrades` 使用 savepoint 保证单 mutation
原子回滚。

## 正确性验证

已覆盖：

- account WAL group commit；
- snapshot 后 WAL tail replay；
- 模拟突然停止后从 snapshot + WAL 恢复；
- projection 追平后 cursor 持久化和 WAL truncation；
- projection 滞后背压；
- 多 WAL record 同批 projection；
- MySQL mutation 顺序、业务错误隔离；
- `SettleTrades` 部分成功后错误触发 savepoint rollback；
- durable store 重启后余额、reservation 和 projection 一致。

执行过：

```text
go test ./...
go test -race -count=1 ./...
go vet ./...
go test -tags=integration ./internal/storage/mysql
```

## 8 小时产物

observer 每 30 秒写入：

```text
runs/20261208T183653Z/observer.jsonl
runs/20261208T183653Z/status.jsonl
runs/20261208T183653Z/itch-replay.log
runs/20261208T183653Z/observer-errors.log
runs/20261208T183653Z/profiles/
```

8 小时结束后生成：

```text
runs/20261208T183653Z/observer-summary.json
```

8 小时完整运行结果、后期吞吐退化（`snapshotLocked` 全库拷贝热点）、挂单集中度与活跃市场覆盖率排查见：

```text
docs/architecture/market-data/p2-soak-remaining-bottlenecks-diagnosis.md
docs/testing/2026-12-09-account-p2-8h-soak-diagnosis/README.md
```
