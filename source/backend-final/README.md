# Crypto exchange from scratch
Build your own crypto-exchange from scratch series

All LIVE recordings can be found on this my YouTube channel.

We are building a complete working crypto exchange from a blank page.
matching engine
orderbooks
frontend

The main goal is to trade ERC20 tokens from our Ganache sandboxed environment.

## Backend layout

```text
cmd/exchange           # current integrated demo entry point
internal/engine        # in-memory order book and matching core
internal/gateway/http  # REST API and exchange orchestration
internal/simulator     # HTTP client, market maker, and load-driving demo tools
```

The current pass only establishes package and directory boundaries. Splitting
HTTP handlers, settlement, persistence, and simulation processes into separate
services will be done incrementally when those responsibilities gain their own
implementation and test surface.

The matching core now uses intrusive FIFO order lists, a price treap, cached
side volumes, crossing limit-order matching, and fixed-slot order pools. See
`docs/business/orderbook/orderbook.md` for the design and measured tradeoffs.

Order IDs use a 63-bit Snowflake layout allocated by `OrderIDSequencer`.
Every exchange process must use a unique node ID:

```sh
SEQUENCER_NODE_ID=0 make run
```

The allowed range is `0..1023`. Order IDs are serialized as JSON strings to
avoid loss of precision in JavaScript clients.

## Commands

```sh
make build
make test
make run
```

## Pool benchmarks

```sh
./scripts/bench-pools.sh
GOMAXPROCS=64 go test ./internal/engine \
  -run '^$' \
  -bench 'Benchmark(OrderPool|SyncOrderPool)Parallel' \
  -benchmem
```

The full script writes race, allocation, GC, latency, `perf`, `goperf`, and
`strace` logs under `docs/testing/2026-11-30-orderbook-pools/`.
