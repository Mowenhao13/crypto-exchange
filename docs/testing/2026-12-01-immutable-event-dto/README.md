# Immutable event DTO test run - 2026-12-01

## Scope

- Branch: `feat/immutable-event-dto`
- Worktree: `/home/halllo-max/projects/crypto-exchange-worktrees/feat-immutable-event-dto`
- Base commit: `c41f52dea89f82c3c22c34dc2d127c8d9b53a77b`
- Change: value-only `TradeEvent`, `OrderStateEvent`, and `Event` queue DTOs;
  per-market event sequencing; immutable `OrderSnapshot` trade results; gateway
  user-order index changed from `*Order` to `OrderID`.
- Environment: 32 logical QEMU vCPUs, 62 GiB RAM, Go 1.26.11, Linux 7.0.

## Commands

```sh
cd source/backend-final

/usr/bin/time -v go test -count=1 -v -race ./...
GODEBUG=gctrace=1 /usr/bin/time -v go test -count=10 -v -race \
  ./internal/engine -run '^TestOrderbookPoolConcurrentEventIsolation$'

go test -count=3 ./internal/engine -run '^$' \
  -bench '^BenchmarkOrderbookEventQueuePool$' -benchmem -benchtime=3s

go test ./internal/engine -run '^$' \
  -bench '^BenchmarkOrderbookPriceLevelIndex$' -benchmem -benchtime=1s

go vet ./...
make build
```

## Correctness

- `go test -count=1 -v -race ./...`: pass.
- Elapsed: 11.99 s.
- CPU utilization reported by `time`: 313%.
- MaxRSS: 203,372 KiB.
- Major/minor page faults: 33 / 134,895.
- No race reports, deadlocks, panics, or crashes.
- `go vet ./...` and `make build`: pass.
- Tests verify that event DTO types contain no pointer, interface, slice, map,
  channel, function, or unsafe-pointer fields.
- Tests verify that `EventQueue.Events()` is a receive channel of `Event`
  struct values, not pointers.
- Tests verify that a pooled order can be released, reset, acquired again, and
  mutated without changing a previously published trade event.
- Tests verify event ordering: `ACCEPTED`, `TRADE`, maker state, final incoming
  state, and `CANCELED`.

## Concurrency stress

The event stress test uses 32 independent `OrderPool` shards, 500
place/cancel/acquire/release iterations per shard, and a concurrent event
consumer. Each iteration emits exactly three order-state events.

| Metric | Value |
|---|---:|
| Repeated race runs | 10 |
| Iterations per run | 16,000 orders |
| Events per run | 48,000 |
| Per-run elapsed | 0.21-0.24 s |
| Total elapsed | 3.26 s |
| MaxRSS | 89,896 KiB |
| Major/minor page faults | 6 / 32,455 |
| Failed or invalid events | 0 |
| Races or crashes | 0 |

After warmup, GC cycles kept the heap target around 3-4 MB. The run completed
without allocation growth proportional to recycled order count, which confirms
that published DTOs are independent of pooled `Order` storage.

## Event benchmark

`BenchmarkOrderbookEventQueuePool` performs place, cancel, and pool release per
operation while a worker drains the event channel.

| Run | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| 1 | 1,679 | 64 | 1 |
| 2 | 1,727 | 64 | 1 |
| 3 | 1,797 | 64 | 1 |

The allocation profile attributes 91.94% of allocated space to `NewLimit`,
which is recreated when the benchmark cancels the only order at a price level.
The event DTOs themselves are value copies and do not appear as per-operation
heap allocations. The 8,192-slot benchmark queue also shows one-time channel
storage allocation; production queue capacity must be tuned against worker
latency and memory budget.

The existing price-level index benchmark remains bounded:

| Price levels | ns/op | B/op | allocs/op |
|---:|---:|---:|---:|
| 100 | 911.8 | 160 | 2 |
| 1,000 | 1,049 | 160 | 2 |
| 10,000 | 1,321 | 160 | 2 |
| 65,536 | 1,542 | 160 | 2 |

## CPU and memory analysis

- CPU profile top functions are runtime lock/select/send paths used by the
  bounded channel handoff. `PlaceLimitOrder` cumulatively accounts for 34.09%
  of samples; channel publication is the dominant internal cost.
- `time.runtimeNow` is visible because every command establishes one timestamp
  for all events in that operation. This preserves deterministic ordering
  within a command.
- The current channel applies backpressure while the orderbook lock is held.
  This preserves linearized event order, but a slow persistence worker will
  eventually stall matching. The next architectural step is a bounded
  single-producer ring buffer or an outbox handoff with explicit overflow and
  shutdown semantics.
- `go tool pprof` allocation samples show no event-payload escape. The largest
  benchmark allocation is price-level creation after cancellation.
- Fragmentation is not directly measurable from Go heap profiles. RSS, page
  faults, allocation profiles, and GC traces are recorded instead.

## Bottlenecks and crashes

- No crashes, deadlocks, or race reports were observed.
- Main measured bottleneck: `chan Event` send and runtime scheduler contention
  under continuous consumer handoff.
- Secondary cost: one `Limit` allocation whenever a benchmark iteration
  recreates an emptied price level.
- The gateway no longer retains engine-owned `*Order` pointers, removing a
  previous lock-scope race between order queries and matching mutations.

## Log index

- `race-tests.log`: full race suite with time and memory metrics.
- `event-pool-stress.log`: ten race-enabled pooled-order stress runs with GC
  trace.
- `benchmark.log`: event queue benchmark, three runs.
- `orderbook-index.log`: price-index scaling benchmark.
- `profile-run.log`: profile-generating benchmark output.
- `cpu-top.txt`, `mem-top.txt`: CPU and allocation profile summaries.
- `profiles/event-pool-cpu.pprof`,
  `profiles/event-pool-mem.pprof`: standard Go profiles.
- `go-vet.log`, `build.log`, `environment.log`: static checks, build, and
  environment details.
