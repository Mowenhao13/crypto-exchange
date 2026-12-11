# MySQL 单机部署与 DAO 边界

## 1. 部署范围

- 部署方式：Ubuntu 20.04 apt 原生安装，systemd 管理，不使用容器。
- 数据库：MySQL Community Server 8.0.42。
- 服务监听：`127.0.0.1:3306`，仅允许本机应用连接。
- 数据库：`crypto_exchange`，字符集 `utf8mb4`。
- 应用账号：`crypto_exchange@127.0.0.1`，权限仅限 `crypto_exchange.*`。
- 应用连接串：保存在 `/etc/crypto-exchange/mysql.env`，文件权限 `0640 root:crypto-exchange`，不得提交到 Git。

## 2. 物理磁盘与日志

参考机器将大容量数据盘 `/dev/sdb2` 持久 bind mount 到 `/data`，系统盘 `/` 只保留程序与系统文件。bind mount 写入 `/etc/fstab`，重启后仍生效。

| 内容 | 路径 | 物理磁盘 |
| --- | --- | --- |
| 数据文件 | `/data/crypto-exchange-data/mysql/` | `/dev/sdb2` |
| redo log | `/data/crypto-exchange-data/mysql/#innodb_redo/` | `/dev/sdb2` |
| binlog | `/data/crypto-exchange-data/mysql/binlog.*` | `/dev/sdb2` |
| 错误日志 | `/data/crypto-exchange-data/logs/mysql/error.log` | `/dev/sdb2` |
| 慢查询日志 | `/data/crypto-exchange-data/logs/mysql/slow.log` | `/dev/sdb2` |
| 临时文件 | `/tmp/` | `/dev/sdb2` |

单机备份也位于 `/dev/sdb2`，因此只能防止逻辑误删，不能防止整块磁盘损坏。生产环境必须把全量备份和 binlog 复制到另一台机器或对象存储。

## 3. 内核与 MySQL 配置

仓库内提供可复现配置：

- `deploy/mysql/zz-crypto-exchange.cnf`
- `deploy/sysctl/99-crypto-exchange-db.conf`

关键策略：

- `innodb_buffer_pool_size=40G`，约占 62 GiB 物理内存的 65%，为同机应用、页缓存和其他进程保留空间。
- `innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`，优先保证资金数据安全。
- `transaction-isolation=READ-COMMITTED`，账户更新配合显式 `SELECT ... FOR UPDATE` 行锁。
- `binlog-format=ROW`。本地 soak 节点没有副本，binlog 只保留 1 小时，避免与
  Exchange WAL、MySQL 数据文件和 Prometheus 数据集争用同一块磁盘。需要
  时间点恢复的生产环境应把 binlog 归档到远端，而不是延长本地保留期。
- 关闭 `general_log`；开启 `slow_query_log`，阈值 `0.1s`。
- `max_connections=500`，连接池由 Go 应用侧限制为最多 50 个连接。
- `vm.swappiness=1`。没有全局关闭 swap，避免数据库内存增长时影响同机其他服务；资金系统仍应通过容量告警避免进入 swap。

安装系统配置：

```sh
sudo install -m 0644 deploy/mysql/zz-crypto-exchange.cnf \
  /etc/mysql/mysql.conf.d/zz-crypto-exchange.cnf
sudo install -m 0644 deploy/sysctl/99-crypto-exchange-db.conf \
  /etc/sysctl.d/99-crypto-exchange-db.conf
sudo sysctl --system
sudo systemctl restart mysql
```

验证：

```sh
sudo systemctl status mysql
sudo mysql -NBe "
  SHOW GLOBAL VARIABLES WHERE Variable_name IN (
    'innodb_buffer_pool_size',
    'innodb_flush_log_at_trx_commit',
    'sync_binlog',
    'slow_query_log',
    'long_query_time',
    'max_connections'
  );"
```

## 4. 数据库与账号初始化

```sql
CREATE DATABASE crypto_exchange
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_0900_ai_ci;

CREATE USER 'crypto_exchange'@'127.0.0.1'
  IDENTIFIED BY '<random-password>';

GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, INDEX, DROP, REFERENCES
  ON crypto_exchange.*
  TO 'crypto_exchange'@'127.0.0.1';
```

连接串写入仅当前用户可读的环境文件：

```sh
sudo install -d -m 0750 -o root -g crypto-exchange /etc/crypto-exchange
sudo install -m 0640 -o root -g crypto-exchange /dev/null \
  /etc/crypto-exchange/mysql.env
```

`/etc/crypto-exchange/mysql.env` 内容格式：

```text
EXCHANGE_MYSQL_DSN="crypto_exchange:<password>@tcp(127.0.0.1:3306)/crypto_exchange?charset=utf8mb4&collation=utf8mb4_0900_ai_ci&parseTime=true&loc=UTC&interpolateParams=true&timeout=5s&readTimeout=30s&writeTimeout=30s"
```

## 5. 数据表与迁移

数据库迁移位于：

```text
source/backend-final/internal/storage/mysql/migrations/
```

主要表：

- `users`：用户身份、密码哈希和状态。
- `user_assets`：多币种可用余额与冻结余额。
- `account_reservations`：订单资金预冻结。
- `account_settlements`：成交结算幂等键。
- `account_operations`：充值、提现成功和提现补偿的账户操作幂等键。
- `trade_settlements`：双边成交结算幂等键和两侧预冻结记录。
- `funding_requests`：充值/提现请求、外部托管引用和当前状态。
- `funding_request_events`：资金请求状态迁移审计流水。
- `ledger_entries`：只追加的资金流水。
- `user_trades`：用户成交明细，按 `user_id + order_id` 查询，按 `trade_id`
  关联 ClickHouse 公共市场成交表。
- `schema_migrations`：迁移版本。

金额列当前使用 `DECIMAL(36, 0)`，对应 Go 侧 `int64` 的整数最小单位。生产环境接入 18 位小数资产时，应改为明确的固定精度金额类型，不能继续用 `float64`。

`ledger_entries` 是账户热写路径，只保留
`idx_ledger_user_currency_id(user_id, currency, id)` 查询索引。历史设计中按
`reservation_id` 和 `reference` 建的两个二级索引已由迁移
`009_ledger_hot_path_indexes.sql` 删除，避免每次冻结、释放和结算都维护额外的
B-Tree。需要按流水引用做全量追查时，使用导出/归档数据或 ClickHouse 投影。

`user_trades` 使用更宽的定点数列：价格和基础币数量为
`DECIMAL(28, 8)`，计价币总额为 `DECIMAL(38, 8)`，手续费为
`DECIMAL(38, 18)`。当前手续费固定为 `0`，`fee_asset` 默认为空字符串；
字段已经保留，未来启用收费无需改表。

成交双表设计见 `docs/architecture/storage/database/trade-events-design.md`。

执行迁移：

```sh
set -a
source /etc/crypto-exchange/mysql.env
set +a
cd source/backend-final
go run ./cmd/migrate
```

迁移命令会开启 `multiStatements`，应用运行时连接不会开启该选项。

## 6. DAO 解耦边界

依赖方向：

```text
cmd/exchange
  -> internal/gateway/http
  -> internal/user, internal/account

internal/storage/mysql
  -> internal/user.Store
  -> internal/account.Store
```

关键约束：

- `internal/engine` 只处理内存订单簿和撮合，不导入 `database/sql`、MySQL driver 或 DAO 包。
- `internal/user` 定义 `Store` 接口，MySQL 实现是 `internal/storage/mysql.UserDAO`。
- `internal/account` 定义 `Store` 接口，MySQL 实现是 `internal/storage/mysql.AccountDAO`。
- 冻结、释放、结算和流水写入在同一个 MySQL 事务内完成，并使用 `SELECT ... FOR UPDATE` 串行化同一账户或预冻结记录。
- 连接串加载和 DAO 组装只发生在 `cmd/exchange`，Gateway 不感知数据库驱动。
- 撮合成交事件后续应通过异步队列进入持久化层；数据库不得进入撮合热路径。

架构守卫测试会检查 `internal/engine` 的传递依赖中不出现数据库 driver 或 storage 包：

```sh
go test ./internal/architecture
```

## 7. 备份与恢复

仓库提供：

- `deploy/mysql/backup.sh`
- `deploy/systemd/crypto-exchange-mysql-backup.service`
- `deploy/systemd/crypto-exchange-mysql-backup.timer`

安装：

```sh
sudo install -m 0750 deploy/mysql/backup.sh \
  /usr/local/sbin/crypto-exchange-mysql-backup
sudo install -m 0644 deploy/systemd/crypto-exchange-mysql-backup.service \
  /etc/systemd/system/
sudo install -m 0644 deploy/systemd/crypto-exchange-mysql-backup.timer \
  /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now crypto-exchange-mysql-backup.timer
```

默认每天 03:15 左右执行一次全量逻辑备份，保留 7 天。binlog 保留 7 天，用于故障后的时间点恢复。备份目录权限为 `0700`。

手工验证备份：

```sh
sudo systemctl start crypto-exchange-mysql-backup.service
sudo ls -lh /data/crypto-exchange-data/backups/mysql/
sudo systemctl status crypto-exchange-mysql-backup.service
```

恢复前必须先停止应用写入，并在隔离实例验证备份可读性。不可直接在生产库上反复试恢复。

## 8. 测试

单元测试和架构守卫：

```sh
cd source/backend-final
go test -v -race ./...
```

真实 MySQL 集成测试：

```sh
set -a
source /etc/crypto-exchange/mysql.env
set +a
cd source/backend-final
go test -v -race -tags=integration ./internal/storage/mysql
```

测试日志、内存、CPU 和 GC 指标记录在 `docs/testing/2026-12-01-mysql-dao/`。

`user_trades` 双表拆分、零手续费字段和索引验证记录在
`docs/testing/2026-12-02-trade-events/`。
