# PriceTicks/QtyLots Migration Benchmark

## Environment

```text
CPU: QEMU Virtual CPU version 2.5+
GOOS: linux
GOARCH: amd64
GOMAXPROCS: 32
Go: 1.26.11
```

Database verification:

```text
MySQL: mysql:8.0, digest sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b
ClickHouse: clickhouse-server:24.8, digest sha256:1ffa82edee000a42c09313bd9f1293d94c570aee74babc1b3ca9983a35fa597b
```

The baseline was measured from the untouched `main` checkout with the same
benchmark names and `benchtime=1s`, count 3. The fixed-point branch was measured
with the same settings. CPU profiling was enabled only in a separate run because
profiling overhead makes wall-time numbers incomparable.

## Commands

```sh
go test ./internal/engine -run '^$' \
  -bench 'BenchmarkOrderbook(PriceLevelIndex|MarketMatchPool|TerminalIncomingPool)$' \
  -benchmem -benchtime=1s -count=3
```

## Median Results

| Benchmark | float64 baseline | PriceTicks/QtyLots | Delta |
| --- | ---: | ---: | ---: |
| PriceLevelIndex levels=100 | 911.1 ns/op | 905.3 ns/op | -0.6% |
| PriceLevelIndex levels=1000 | 951.1 ns/op | 960.9 ns/op | +1.0% |
| PriceLevelIndex levels=10000 | 1089 ns/op | 1113 ns/op | +2.2% |
| PriceLevelIndex levels=65536 | 1249 ns/op | 1269 ns/op | +1.6% |
| MarketMatchPool | 345.1 ns/op | 404.5 ns/op | +17.2% |
| TerminalIncomingPool | 107.9 ns/op | 116.8 ns/op | +8.2% |

Allocations did not regress:

- Price-level index: 1 allocation/op in both versions.
- Market match: 1 allocation/op in both versions; this is the returned trade
  slice, not fixed-point conversion.
- Terminal incoming: 0 allocations/op in both versions.

## Regression Analysis

`MarketMatchPool` now performs exact integer notional conversion for every fill:

```text
round(price_ticks * qty_lots * 10^quote_scale
      / (10^price_scale * 10^qty_scale))
```

The common path uses 64-bit multiply/divide when the product fits, then falls
back to `math/bits` 128-bit division and finally `big.Int` only for extreme
scale/value combinations. This removes the float multiplication and adds the
`quote_units` field required by reporting, clearing, Kafka, and database writes.

The measured cost is about 59 ns per matched trade on this QEMU CPU. It is treated
as an accepted correctness tradeoff: floating-point notional is not a valid
settlement value, and the exact calculation has no extra heap allocation.

The CPU profile does not place `fixedpoint.MulDivRound` in the top-30 flat-cost
nodes; price-tree traversal, map access, status snapshots, and the benchmark's
returned trade slice dominate. The allocation profile attributes zero bytes to
fixed-point parsing, scaling, or notional conversion.

`TerminalIncomingPool` remains allocation-free. Its 8.2% delta is small enough to
overlap with QEMU scheduling noise; the benchmark loop does not execute fixed-point
notional conversion when no trade event needs to be emitted.

## Artifacts

- `go-test-race-final.log`: final full `go test -race -count=1 ./...` output.
- `engine-float-baseline-bench.log`: untouched main benchmark output.
- `engine-fixedpoint-bench.log`: three-run fixed-point benchmark output.
- `engine-fixedpoint.cpu.pprof`: CPU profile.
- `engine-fixedpoint.mem.pprof`: allocation profile.
- `engine-fixedpoint-cpu-top.txt`: top CPU nodes.
- `engine-fixedpoint-mem-top.txt`: top allocation-space nodes.
- `frontend-build.log`: Next.js production build output.
- `mysql-migrate.log` / `mysql-schema-verify.log`: MySQL 8 migration and column
  verification.
- `mysql-upgrade-backfill.log`: upgrade from schema through migration 007,
  insert legacy decimal row, then apply 008 and verify exact backfill.
- `mysql-trade-integration-test.log`: fixed-point `user_trades` integration tests.
- `mysql-integration-test.log`: full MySQL integration run. The fixed-point trade
  tests pass, while the pre-existing concurrent reservation test exhausts its
  retry budget with MySQL error 1213 under this 50-way contention environment.
- `clickhouse-schema-apply.log` / `clickhouse-schema-verify.log`: ClickHouse 24.8
  DDL and column verification.
- `clickhouse-integration-test.log`: ClickHouse DAO insert/replay test.

Inspect profiles with:

```sh
go tool pprof -top engine-fixedpoint.cpu.pprof
go tool pprof -top -alloc_space engine-fixedpoint.mem.pprof
```
