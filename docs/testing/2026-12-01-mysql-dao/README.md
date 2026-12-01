# MySQL 单机部署与 DAO 测试 - 2026-12-01

## 范围

- 分支：`feat/mysql-dao`
- 基础提交：`c41f52d`
- 变更：MySQL 8.0 原生单机部署、账户与用户 DAO、迁移、备份、架构守卫，
  并完成与 immutable event、原子余额生命周期和双边 `SettleTrade` 的合并。
- 数据库：MySQL 8.0.46，systemd 管理，监听 `127.0.0.1:3306`。
- 数据、redo、binlog、错误日志和慢查询日志均位于 `/dev/sda2`。
- 账户写路径采用 MySQL 事务和 `SELECT ... FOR UPDATE`，撮合引擎无数据库依赖。

## 命令

```sh
cd source/backend-final
go test -count=1 -v -race ./...
go vet ./...
make build

set -a
source /etc/crypto-exchange/mysql.env
set +a
go test -count=1 -v -race -tags=integration \
  -cpuprofile=../../docs/testing/2026-12-01-mysql-dao/mysql-integration-cpu.pprof \
  -memprofile=../../docs/testing/2026-12-01-mysql-dao/mysql-integration-mem.pprof \
  ./internal/storage/mysql
```

## 结果

| 项目 | 结果 |
| --- | --- |
| 全量单元测试 + race | 通过 |
| 架构边界测试 | 通过 |
| `go vet ./...` | 通过 |
| `make build` | 通过 |
| MySQL 真实集成测试 | 4/4 通过 |
| 双边成交资金结算 | 原子提交、幂等重放通过 |
| 演示钱包持久化账户 | 用户 `7/8/666` 可创建 MySQL 账户 |
| 并发防透支测试 | 50 个并发预冻结中恰好 25 个成功 |
| race warning | 0 |
| 崩溃 | 0 |
| swap 使用 | 0 |

全量测试指标：

- Wall time：13.74 s
- User CPU：44.76 s
- System CPU：1.69 s
- CPU 利用率：338%
- 最大 RSS：202,656 KiB
- Major page faults：38
- Minor page faults：143,509

MySQL 集成测试指标：

- Wall time：8.68 s
- User CPU：6.50 s
- System CPU：0.24 s
- CPU 利用率：77%
- 最大 RSS：72,508 KiB
- Major page faults：0
- Minor page faults：20,185
- `Innodb_log_waits`：0

## CPU Profile

本次同时开启 `-race`，因此 profile 中 race detector 占主要开销：

- `__tsan_read`：36.21%
- bcrypt 密码哈希：累计 35.45%
- race runtime：约 30%
- `AccountDAO.Reserve`：2.42%，其中没有显著 SQL 解析或序列化热点

完整 profile：

- `mysql-integration-cpu.pprof`
- `mysql-integration-cpu-top.txt`
- `mysql-integration-mem.pprof`
- `mysql-integration-mem-top.txt`
- `mysql-integration-build.log`
- `mysql-profile-run.log`

## 内存与 GC

- MySQL systemd `MemoryCurrent` 约 3.88 GiB，`MemoryPeak` 约 3.89 GiB。
- 配置的 buffer pool 为 40 GiB，但 MySQL 按访问逐步填充；测试后
  `Innodb_buffer_pool_bytes_data` 约 30 MiB，空闲页充足。
- 账户单元测试使用 `-count=3` 和 `GODEBUG=gctrace=1`。
- 测试堆在约 1-25 MiB 间波动，没有持续增长；GC CPU 约 1%-9%。
- 本测试是短时正确性验证，不代表生产长稳结论。

## 已发现瓶颈

### 1. 同一账户行锁争用

50 个 goroutine 对同一用户、同一币种并发冻结时，所有请求必须串行等待
`user_assets` 行锁。慢查询日志记录到：

- `SELECT ... FOR UPDATE` 锁等待约 104-124 ms。
- `Rows_examined=1`，说明 `uk_user_currency` 索引命中，没有全表扫描。
- 测试结束时累计 `Slow_queries=237`，其中包含此前重复运行。

这是当前线性一致防透支语义的预期代价，不是索引缺失。后续优化方向：

- 按账户哈希分片，将热点账户分配到独立单写者队列。
- 账户写请求合并或批处理，减少事务次数。
- 在保证幂等和可恢复性的前提下缩短事务持锁时间。
- 不应直接移除 `FOR UPDATE` 或行锁来换取表面吞吐，否则可能破坏资金正确性。

### 2. 用户 ID 分配存在重启后的索引探测

当前单机用户 ID 由进程内原子计数配合主键存在性查询生成。服务重启后，
会从低 ID 开始探测已有主键。用户量大时会形成额外主键点查和启动延迟。

后续应改为数据库序号分配器或正式 Snowflake/号段服务，并保持 `user_id`
唯一约束不变。

### 3. 测试清理语句主导 Performance Schema

`TRUNCATE TABLE` 是集成测试清理动作，不是应用 SQL；它排在语句总耗时前列
不代表线上热点。应用事务的主要可观测成本是同一账户的行锁等待。

### 4. 备份仍在同一物理磁盘

每日备份和 binlog 都在 `/dev/sda2`。当前备份只能处理逻辑误操作，不能覆盖
整盘故障。生产环境必须将备份和 binlog 异步复制到独立磁盘或远端对象存储。

## 结论

MySQL 单机部署、迁移、连接池、事务 DAO、并发防透支、架构边界和备份链路
均已验证。当前主要限制是热点账户的行锁串行化，以及单机磁盘故障域；这两项
应进入后续 staging 压测和分布式账户设计。
