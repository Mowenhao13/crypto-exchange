# Matching Engine Benchmark Adapter

This adapter exposes `internal/engine.Orderbook` to the external
`matching-engine-benchmark` through its C ABI.

It intentionally bypasses the HTTP gateway, sequencer, WAL, Kafka, and storage
layers. The benchmark measures the single-symbol in-memory matching core, so the
adapter creates one `Orderbook` per benchmark process and maps the benchmark's
integer ticks and quantities directly to the engine's numeric fields. The
harness-provided engine capacity is used to preallocate the GTC order pool, with
one additional slot for the in-flight incoming order.

## Build

```sh
./scripts/build-mebench-adapter.sh
```

The default output is `bin/mebenchadapter.so`. Pass a path to override it:

```sh
./scripts/build-mebench-adapter.sh /tmp/mebenchadapter.so
```

## ABI Mapping

- `NEW`: `PlaceLimitOrderSpec`, with `ioc` mapped to `TimeInForceIOC`.
- `CANCEL`: `OpenOrder` for the authoritative resting state, then
  `CancelOrderByIDAt`.
- `MODIFY`: execute the native `MoveOrderByIDAt` path at the new price and
  quantity, preserving the benchmark order ID and losing queue priority in one
  orderbook critical section.
- `TRADE`: generated from the engine's returned `TradeEvent` values.
- Audit queries: forwarded to `BestBidPrice`, `BestAskPrice`, and
  `DepthAtPrice`, which read the engine's actual price treap and level index.

The adapter exports `engine_on_batch` because per-message cgo crossings would
measure the Go runtime boundary rather than the matcher. Reports are collected
in a bounded batch buffer and pushed to the harness transport in one cgo call.

Runtime tuning is opt-in:

```sh
ME_GOMAXPROCS=2 \
ME_GOGC=100 \
ME_CPUPROFILE=/tmp/mebench-cpu.pprof \
ME_MEMPROFILE=/tmp/mebench-heap.pprof \
ME_MEMSTATS=1 \
./harness --engine ./mebenchadapter.so
```

When unset, the adapter leaves Go runtime defaults unchanged.
