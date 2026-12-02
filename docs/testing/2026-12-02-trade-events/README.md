# 成交事件双表与 ClickHouse 部署测试 - 2026-12-02

> 20,000,000 / 50,000,000 行扩展压测见
> `docs/testing/2026-12-02-trade-storage-scale/README.md`。

## 范围

- 分支：`feat/trade-events`
- 基础提交：`26cbdd7`
- 新增 MySQL `user_trades` 与 ClickHouse `market_trades`。
- 增加本机非容器 ClickHouse 配置、建表脚本和部署文档。
- 当前手续费固定为 `0`；`fee` 和 `fee_asset` 字段保留。
- `trade_id` 设计采用独立 Snowflake 序列，不把 symbol/shard ID 编入 ID。

## 命令

```sh
cd source/backend-final
go test -count=1 -v -race ./...
go vet ./...
make build

set -a
source /etc/crypto-exchange/mysql.env
set +a
go run ./cmd/migrate
go test -count=1 -v -race -tags=integration \
  -cpuprofile=../../docs/testing/2026-12-02-trade-events/mysql-integration-cpu.pprof \
  -memprofile=../../docs/testing/2026-12-02-trade-events/mysql-integration-mem.pprof \
  ./internal/storage/mysql

cd ../..
./deploy/clickhouse/apply-schema.sh
```

## 结果

| 项目 | 结果 |
| --- | --- |
| 全量单元测试 + race | 通过 |
| `go vet ./...` | 通过 |
| `make build` | 通过 |
| MySQL 迁移 | 通过，`004_trade_events` 已登记 |
| MySQL 真实集成测试 | 5/5 通过 |
| `user_trades` 幂等唯一键 | 通过 |
| `user_id + order_id` 查询 | 命中 `idx_user_trades_user_order` |
| 零手续费默认值 | `fee=0.000000000000000000`、`fee_asset=''` |
| ClickHouse 建表 | 通过 |
| ClickHouse 写入/查询/清理 | 通过 |
| race warning | 0 |
| 应用崩溃 | 0 |
| swap 使用 | 0 |

## 全量测试指标

- Wall time：24.37 s
- User CPU：67.15 s
- System CPU：5.58 s
- CPU 利用率：298%
- 最大 RSS：207,160 KiB
- Major page faults：87
- Minor page faults：629,824
- `go vet`：1.14 s，最大 RSS 89,928 KiB
- `make build`：1.95 s，最大 RSS 224,732 KiB

详细日志：

- `race-tests.log`
- `race-tests.time.log`
- `go-vet.log`
- `go-vet.time.log`
- `build.log`
- `build.time.log`

## MySQL 测试

5 个集成测试全部通过：

- 用户与账户 DAO。
- 演示钱包持久化账户。
- 50 个并发预冻结防透支。
- 双边成交结算原子性、幂等性。
- `user_trades` 表结构、唯一键、索引和零手续费字段。

集成测试指标：

- Wall time：10.50 s
- User CPU：8.06 s
- System CPU：0.81 s
- CPU 利用率：84%
- 最大 RSS：170,160 KiB
- Major page faults：10
- Minor page faults：55,311

### 10 万行索引压测

插入 10 万行成交后：

- 表数据约 13.52 MiB。
- 索引约 14.55 MiB，索引/数据比约 1.08。
- 插表、分析和验证总计 3.18 s。
- `EXPLAIN ANALYZE` 显示单订单查询命中
  `idx_user_trades_user_order`，实际耗时约 0.0275 ms，扫描 1 行。

当前索引是功能导向：幂等唯一键、订单详情覆盖索引和用户时间流水索引。若后续
确认产品不需要通用时间流水查询，可以移除 `idx_user_trades_user_created`，
减少写放大后再压测。

### GC

`user_trades` 测试以 `-count=3`、`GODEBUG=gctrace=1` 运行：

- 测试进程堆在约 2-20 MiB 间波动。
- GC CPU 占比约 0%-5%。
- 没有持续堆增长。
- `race + profile` 运行的最大 RSS 为 170,160 KiB。

日志：

- `mysql-integration.log`
- `mysql-integration.time.log`
- `mysql-user-trades-index.log`
- `mysql-user-trades-gc.log`
- `mysql-user-trades-gc.time.log`
- `mysql-schema.log`

## CPU 与内存 Profile

MySQL 集成测试在 race detector 下运行：

- `__tsan_read`：38.89%
- `racecall` 与相关 race runtime：约 30%
- bcrypt/blowfish：约 32%
- 新增 `user_trades` schema 验证没有形成应用 CPU 热点

Profile：

- `mysql-integration-cpu.pprof`
- `mysql-integration-cpu-top.txt`
- `mysql-integration-mem.pprof`
- `mysql-integration-mem-top.txt`

CPU profile 的本地测试二进制已被 `go test` 清理，部分符号只能依赖 profile
内记录；主要调用路径仍可识别。

## ClickHouse 压测

环境：

- ClickHouse `24.8.14.39` LTS，systemd 原生安装。
- 监听 loopback；服务时区 `UTC`。
- 200,000 行合成成交，2 个 symbol，按月份形成 10 个 active parts。
- 落盘约 696.29 KiB。

4 并发查询：

| 查询 | 次数 | 平均服务端耗时 | p95 | 平均读取行数 |
| --- | ---: | ---: | ---: | ---: |
| `symbol + 时间范围` 聚合 | 20 | 11.80 ms | 32.05 ms | 42,480 |
| `symbol + 时间范围 + trade_id` 点查 | 50 | 5.52 ms | 7.00 ms | 13,600 |

`clickhouse-benchmark` 端到端 QPS：

- 聚合查询：98.236 QPS。
- 点查：222.321 QPS。

资源：

- 压测后 cgroup `MemoryCurrent` 约 225.8 MB。
- cgroup `MemoryPeak` 约 309.9 MB。
- 进程 RSS 约 507.6 MiB。
- ClickHouse `MemoryTracking` 约 532.2 MB。
- 后台 merge/mutation 任务在测试结束时为 0。

分配器在短时 20 万行写入后保留了明显内存缓存，不能据此推断泄漏。Kubernetes
前需要做更长时间 staging 压测，并监控 `MemoryTracking`、active parts 和 merge
backlog。

日志：

- `clickhouse-schema-verify.log`
- `clickhouse-benchmark.log`
- `clickhouse-benchmark-query-log.txt`
- `clickhouse-resources-after.log`
- `clickhouse-runtime.log`

## MySQL 对照压测

使用与 ClickHouse 相同的 200,000 行成交数据、相同聚合查询和带 `trade_id` 的
点查。MySQL 表使用 `trade_id` 主键，并额外创建
`(symbol, created_at, trade_id, quote_qty)` 覆盖索引；Go Benchmark 固定
`GOMAXPROCS=4`、4 个连接，分别执行 20 次聚合和 50 次点查。

两张基准表：

| 指标 | ClickHouse | MySQL |
| --- | ---: | ---: |
| 行数 | 200,000 | 约 198,702（InnoDB 估算） |
| 数据与索引占用 | 约 696 KiB | 数据 23.56 MiB + 索引 10.56 MiB |
| 聚合吞吐 | 98.236 QPS | 122.527 QPS（8.161 ms/op） |
| 聚合平均耗时 | 11.80 ms | 8.16 ms |
| 点查吞吐 | 222.321 QPS | 10,123.694 QPS（0.0988 ms/op） |
| 点查平均耗时 | 5.52 ms | 0.0988 ms |
| 聚合读取行数 | 42,480 | 42,480，全部来自覆盖索引 |
| 点查读取行数 | 13,600 | 1（主键直接定位） |

结果说明：

- 在 20 万行、数据已被缓存的小规模场景下，MySQL 覆盖索引聚合略快于
  ClickHouse，因为数据量小且没有跨节点网络和列式扫描调度开销。
- MySQL 点查具有明显优势，因为查询常量能直接定位主键；ClickHouse 点查是
  OLAP 引擎的非典型路径，即使有布隆过滤器仍会读取多个 granule。
- ClickHouse 的存储占用约低 49 倍，主要来自列式编码和压缩。
- 该结果不能外推到长期全量行情。随着行数、时间跨度和并发增加，MySQL 覆盖
  索引会持续膨胀，写入维护成本也会上升；ClickHouse 的列裁剪、分区和并行扫描
  优势才会体现。
- 因此现有定位不变：公共市场成交长期存储和 K 线聚合放 ClickHouse，用户订单
  明细和按 `user_id + order_id` 的点查放 MySQL。

Benchmark 日志：

- `mysql-market-aggregate-benchmark.log`
- `mysql-market-aggregate-benchmark.time.log`
- `mysql-market-point-benchmark.log`
- `mysql-market-point-benchmark.time.log`
- `mysql-market-trades-load.log`
- `mysql-market-trades-load.time.log`

## 已发现问题

### 1. 最新版 ClickHouse 在当前 QEMU CPU 上崩溃

`26.11.7.10` 的 server post-install 阶段触发 `Illegal instruction`，退出码 132。
当前虚机 CPU 只暴露到 SSE4.2/POPCNT/AES，不满足该构建新增的指令集基线。

处理：

- 三个 ClickHouse 包统一降到并锁定 `24.8.14.39`。
- 已在当前机器验证服务和 SQL 正常。
- 后续更换宿主机或 K8s 节点时，应重新验证镜像/包的 CPU 基线，再解除 hold。

记录：`clickhouse-installation-incident.log`。

### 2. 后台合并线程预算配置冲突

初始 `background_pool_size=8`，默认 mutation 空闲项阈值为 20，而可用并发预算
只有 `8 * 2 = 16`，服务拒绝启动。调整为 `background_pool_size=16` 后恢复。

### 3. Decimal 编码器限制

`Delta` codec 不支持 Decimal。价格与数量改为 `ZSTD(1)`，整数 ID 和时间继续使用
`Delta + ZSTD`。该错误已由真实建表验证捕获。

### 4. Decimal256 精度展开

`Decimal256(8)` 在 24.8 中展开为 `Decimal(76,8)`，超过业务需要。改为显式
`Decimal(38,8)`，与 MySQL 计价币总额精度一致。

### 5. 点查仍会读取非目标 granule

`trade_id` 布隆过滤器能减少扫描，但单靠全局成交 ID 的精确点查仍读取约 1.36 万
行。应用查询必须同时携带 `user_trades` 中已有的 `symbol` 和时间范围，才能按
分区和稀疏主键进一步裁剪。

## 结论

两张成交表、MySQL 用户索引、ClickHouse 分区模型和非容器部署链路均已验证。
当前主要限制是单机 ClickHouse 的 CPU 基线、内存缓存增长和单节点故障域；这些
需要在 staging 长稳压测及后续 K8s/多副本阶段继续验证。
