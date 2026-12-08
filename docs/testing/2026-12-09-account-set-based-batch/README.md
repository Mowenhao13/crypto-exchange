# Account 集合式批量 SQL 压测记录

## 目标

P0 修复后 account writer 长期接近 `99%` busy，系统吞吐稳定在约
`550~600 cmd/s`。本轮 P1 将同一 reservation chunk 内的逐条 SQL 改为：

```text
SELECT reservations ... WHERE reservation_id IN (...) FOR UPDATE
SELECT balances ... WHERE (user_id, currency) IN (...) FOR UPDATE
按输入顺序在内存中逐条校验并变更余额
UPDATE 每个受影响的余额行
INSERT reservations (...), (...), ...
INSERT ledger_entries (...), (...), ...
```

业务错误仍按请求返回；基础设施错误仍回滚当前 MySQL transaction。

## 代码提交

```text
5472c30 fix(mysql): convert api key json params to utf8mb4
13408a3 perf(account): use set-based reservation batches
ac7b15f perf(mysql): bound binlog and ledger index growth
```

`interpolateParams=true` 会让 JSON 参数以 binary 字符集发送。API key 创建 SQL
已使用 `CONVERT(? USING utf8mb4)`，完整 integration suite 覆盖了创建、读取、
认证、撤销和冻结用户流程。

## 对比结果

P0 基线，近 5 分钟：

```text
accepted throughput     546.7 cmd/s
account writer busy     99.2%
account queue depth     9
batch p99               2.43 s
```

P1 最终窗口，完整 5 分钟：

```text
accepted throughput      2488.6 cmd/s
ITCH command throughput  2480.4 cmd/s
account writer busy      97.2%
account queue depth      0
max account transaction  2.120 s
batch p50                 0.180 s
batch p95                 0.460 s
batch p99                 0.866 s
>10 s overflow ratio      0
replay errors             0
failed account batches    0
service restarts          0
```

吞吐提升约 `4.55x`，p99 从约 2.43 秒降至 0.866 秒。

## 正确性检查

运行中持续检查：

```text
negative user_assets                  0
frozen balance vs reservation sum    0 mismatches
replay errors                        0
failed account batches               0
sequencer in-flight                  0
```

真实 MySQL integration suite 覆盖：

```text
40 条 reservation 跨多个 chunk
逐条 insufficient funds
重复 reservation 幂等
reservation terms conflict
缺失 reservation release
批量 release 和余额恢复
API key JSON 写入
```

## 磁盘保护

P1 压测初期发现本机磁盘仅剩约 20GB，MySQL binlog 占 14GB，保留期为 7 天。
本地 soak 节点没有副本，因此：

- binlog 保留期改为 1 小时；
- 清理过期 binlog 后释放约 13GB；
- ledger 删除当前 DAO 不使用的 reservation/reference 二级索引；
- 只保留 `idx_ledger_user_currency_id(user_id, currency, id)`。

最终窗口约运行 5 分钟时：

```text
ledger file size   160 MB
WAL directory       80 MB
root filesystem    34.2 GB available
binlog total        1.25 GB
```

## 当前 8 小时窗口

```text
run directory:
/var/lib/crypto-exchange/nasdaq-multisymbol-soak/runs/20261208T170450Z

database:
crypto_exchange_p1_final

build:
ac7b15f+set-based-final-20261209
```

Exchange、ITCH replay、observer 和 monitoring 均处于 `active/running`。
observer 每 30 秒采样，8 小时结束后生成：

```text
runs/20261208T170450Z/observer-summary.json
```

早期 5 分钟窗口内 ITCH queue depth 随 source burst 在数百到数千之间波动，
但外部队列有界，sequencer 和 account queue 均能清空，p99 保持在 1 秒附近。
