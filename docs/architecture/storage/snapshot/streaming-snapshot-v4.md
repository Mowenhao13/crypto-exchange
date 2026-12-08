# Streaming Snapshot V4

## 目标

快照路径不再先构造完整 `EngineSnapshot`。编码器在同一次 orderbook ownership
boundary 内遍历 asks、bids 和 FIFO order chain，把固定长度记录直接写入有界
chunk buffer。

核心模块：

- `engine.Orderbook.VisitBook`：单次锁边界内遍历双侧，支持 context、错误早停和
  O(1) `BookMeta`。
- `engine.BookRestoreBuilder`：事务式恢复；checksum 和结构校验全部通过后才提交，
  失败时归还 order arena 与 price node。
- `snapshot.WriteBundleStream`：V4 chunk stream + Bundle V2，向前写入，不依赖 seek。
- `snapshot.ReadBundleStream`：边读边校验 chunk/stream CRC，直接恢复目标 orderbook。
- `snapshot.Store.LoadHeader`：WAL 截断路径只读取轻量 header。
- `wal.Follower`：不获取 WAL 写锁，按 durable index 增量读取已 fsync 记录。
- `snapshot.ShadowSnapshotter`：独立影子订单簿消费 WAL，静默流式写快照并发布
  manifest，主撮合热路径不参与磁盘 I/O。

## Snapshot V4

```text
Header (48 bytes + market)
  magic / version / headerSize
  flags / marketLen
  priceScale / qtyScale / quoteScale
  scaleVersion
  WALIndex / Timestamp / orderCountHint
  headerCRC32

Chunk 0: [chunkLen:4][payload][chunkCRC32:4]
Chunk 1: ...
EOF:     [chunkLen=0:4]

Trailer (40 bytes)
  trailerMagic
  askLevels / bidLevels / orderCount / payloadBytes
  streamCRC32
```

每个 level 使用 21 字节，每个 order 使用 62 字节。价格、剩余数量、原始数量和
成交量均写成有符号 `int64` 的二进制补码，不再写 `float64` 位模式。
`streamCRC32` 覆盖 header、market、全部 chunk payload 和 trailer prefix。

## 单一持久化格式

- Snapshot 只写入和读取 V4，不保留 V1/V2/V3 frame decoder。
- Bundle 只写入和读取 V2，不保留 Bundle V1 分支。
- `Snapshot` / `BookSnapshot` Go DTO 仅作为高层调用适配器；落盘前统一转换为
  live `Orderbook` 并按 V4 流式编码。

## 一致性边界

Benchmark 快照在 prefill 完成、benchmark workload 开始前执行。每个 worker 的
orderbook 使用 `SingleWriter:true`，因此调用 `WriteSnapshotBundleSet` 前必须保证
worker 静默；编码和恢复按 worker shard 并行。

生产模式通过 `EXCHANGE_SHADOW_SNAPSHOT=true` 启用 shadow snapshotter：

1. 主引擎正常恢复并启动。
2. Shadow 从当前 WAL index + 1 开始追赶独立订单簿。
3. `wal.DurableIndex` 限制 follower 只消费已成功 fsync 的记录。
4. 到达目标 index 后发布 Bundle V2 + manifest。
5. `OnPublished` 才允许 `TruncateBefore(index+1)`。
6. 下次启动优先从 bundle + manifest 恢复，再从 `index+1` 重放 WAL。

跨进程模式使用 `wal.SealedDurableIndex`：只消费已经 rotate、fsync 并封存的 segment，
active segment 暂不读取，因此不会把结构完整但尚未 fsync 的记录发布到快照。

独立进程可运行：

```sh
go run ./cmd/snapshotter \
  -wal-dir ./data/wal/commands \
  -bundle ./data/snapshots/exchange.bundle \
  -markets ETH-USDT,BTC-USDT
```

主进程设置 `EXCHANGE_SHADOW_SNAPSHOT=true` 与
`EXCHANGE_SHADOW_SNAPSHOT_EXTERNAL=true` 后，只轮询已发布 manifest，并在确认 manifest
后执行 WAL 截断，不会在撮合进程内启动 shadow 写盘。

## 失败语义

- 写盘始终使用 `.tmp`，失败或取消不会替换上一版有效文件。
- V4 chunk CRC 在 chunk 边界立即失败，stream CRC 捕获丢块、重排和截断。
- 恢复失败时目标 `Orderbook` 保持为空，已申请 arena slot 全部归还。
- manifest 写入成功并按目录 fsync 后才触发 WAL 截断。
