# Static Replay Partition Verification

日期：2026-12-09

分支：`codex/multi-symbol-nasdaq`

## 验证范围

- NASDAQ `StockLocate` 峰值 1 秒扫描。
- 32 CPU 静态加权装箱。
- 每分区独立有界 SPSC ring。
- 每分区长期单 consumer 和 Linux CPU affinity。
- 同股 FIFO；阻塞一个分区不影响其他分区。
- 全量单元测试、race detector 和 vet。

## 静态计划

输入：

```text
/var/lib/crypto-exchange/market-data/nasdaq/itch/2025-11-28/S112825-v50.txt.gz
```

输出：

```text
partition-plan.json
```

关键结果：

```text
stocks                      12056
partitions                     32
scan wall time          3m46.02s
scan CPU                        96%
scan max RSS                14960 KiB
plan SHA-256  5892287aafe40838d2eb5f7006a99ae96d0322f390e229ec25d66b5755c464f3
```

分区峰值权重：

```text
minimum partition weight       136571
maximum partition weight       165223
sum of partition weights      4399259
```

头部股票：

```text
stock   locate   peak messages / second   total messages
NVDA      7685                     165223          4554704
TSLA     10793                      98591          2822352
TQQQ     10719                      81262           988247
AMZN       515                      79997          1270307
META      6821                      53199           836176
PLTR      8406                      49688          1428472
AAPL        24                      48050          1224886
MSFT      7112                      46676           852958
```

NVDA 被单独放入 partition 0。其余分区权重位于
`136571..136589`，冷门股票被聚合，而不是均匀哈希后形成随机热点。

完整扫描日志：

```text
partition-scan.log
```

## 并发与顺序回归

`cmd/itchreplay` 集成测试启动两个专用分区：

1. AAPL locate 固定到 partition 0。
2. MSFT locate 固定到 partition 1。
3. 测试 appender 阻塞 AAPL batch。
4. MSFT batch 在 AAPL 释放前完成。
5. AAPL 的 Add/Add/Delete 命令保持源文件顺序，Delete 引用第一个 Add 的订单号。

同一测试证明：

- 分区之间没有共享 worker 或命令 limiter；
- 同股不会并行处理；
- 一个分区阻塞不会全局阻塞另一个分区。

## 自动化结果

```text
go test -count=1 ./...       PASS
go test -race -count=1 ./... PASS
go vet ./...                 PASS
```

日志：

```text
go-test.log
go-test-race.log
go-vet.log
```

## 市场挂单分档

第二轮压测前将挂单限制改为：

```text
process total             65536
per worker                65536
ultra-hot (>=100k msg/s)  32768
active    (>=10k msg/s)    4096
normal    (>=1k msg/s)      256
cold                        64
```

`max-inflight-commands` 从每分区 512 降到 256。旧配置下 32 个分区理论上可同时
持有 16384 条在途命令，实测出现 52 次 sequencer ingress full，14% 左右的 UDS
batch 落在 1 到 2.5 秒桶。新配置把理论瞬时在途上限降到 8192，仍允许每分区
两个 128-command batch 并行。

分档测试：

```text
go-test-limits.log
go-test-race-limits.log
```

## 尚存边界

本轮只重构 replay 入口和提交路径。Exchange 内部仍保留全局 Sequencer 和单个
command WAL，因此完整撮合路径的跨分区无全局序列化尚未实现。详见：

```text
docs/architecture/market-data/replay-partitioning.md
```
