# Strongly Typed SPSC Ring Buffer - 2026-12-02

## Scope

Branch: `feat/ringbuffer-core`

Base commit: `a823bad0957a45bd6bcc19cecc713bb161357dbd`

Changed path:

- `internal/ringbuffer/spsc`: strongly typed generic SPSC ring buffer.
- `internal/engine/event.go`: trade-event handoff now stores `Event` values in
  the SPSC ring.
- `internal/gateway/http/persistence.go`: event pump uses `Next(ctx)` and
  `TryNext()`.
- Event consumers and tests were migrated away from the data-carrying channel.

The matching core remains the single writer for each market. Channels in
`EventQueue` carry only coalesced wake-up signals.

## Results

All functional, race, vet, stress, and Porcupine checks passed.

| Check | Result |
| --- | --- |
| `go test ./...` | Pass |
| `go test -race -count=1 ./...` | Pass |
| `go vet ./...` | Pass |
| 25 repeated FIFO/concurrency/Porcupine runs | Pass |
| 10 repeated race-enabled concurrency/Porcupine runs | Pass |
| Capacity one boundary | Initially failed, fixed |
| Crashes | None |
| Data races | None |

The capacity-one test exposed an ambiguity in using only slot sequence values to
detect a full ring. `TryPush` now also checks `tail-head` against capacity. The
full suite passed after that correction.

## Benchmark

The benchmark was run five times on the same QEMU 32-vCPU environment.

| Implementation | Mean latency | Allocation |
| --- | ---: | ---: |
| Channel baseline | 1682.80 ns/op | 64 B/op, 1 alloc/op |
| SPSC EventQueue | 1268.60 ns/op | 64 B/op, 1 alloc/op |
| Direct SPSC push/pop | 51.04 ns/op | 0 B/op, 0 allocs/op |

The trade-event benchmark improved by approximately 24.6% while preserving the
same allocation count. The remaining allocation is from the existing
`NewLimit` benchmark fixture, not the ring buffer.

## Runtime Profile

Profile run:

- Wall time: 7.24 s
- CPU samples: 13.89 s, about 191.83% process CPU
- Maximum RSS in the separately timed 3 s benchmark: 85,736 KiB
- User CPU: 9.91 s
- System CPU: 0.56 s
- Major page faults: 4
- Minor page faults: 27,096
- Voluntary context switches: 33,268
- Involuntary context switches: 63
- Heap live size remained around 3-4 MiB during steady-state benchmark GCs
- GC trace count: 135 lines, including build/test process startup

CPU hotspots:

- `spsc.Ring[Event].TryPop`: 28.15% flat.
- `spsc.Ring[Event].TryPush`: 15.19% flat.
- `EventQueue.TryNext`: 36.57% cumulative.
- `EventQueue.Next`: 42.76% cumulative.
- `EventQueue.Publish`: 18.43% cumulative.

`TryPop` includes copying and clearing the 272-byte event envelope. This is the
main remaining cost in this path. The result is still faster than the channel
baseline, and the ring itself has no per-operation allocation.

## Logs

- `environment.log`: hardware and Go runtime.
- `unit-tests.log`: full unit and integration test output.
- `race-tests.log`: uncached full Race Detector run.
- `go-vet.log`: static analysis.
- `stress.log`: 25 repeated queue tests.
- `race-stress.log`: 10 repeated race-enabled queue tests.
- `porcupine.log`: concurrent history model check.
- `benchmark-channel-baseline.log`: channel implementation on `main`.
- `benchmark-spsc-eventqueue.log`: strongly typed EventQueue.
- `benchmark-spsc-direct.log`: direct generic ring benchmark.
- `resource-usage.log`: wall time, CPU, RSS, page faults, and context switches.
- `gc-trace.log`: `GODEBUG=gctrace=1` output.
- `cpu-top.log`, `mem-alloc-top.log`, `mem-inuse-top.log`: standard pprof views.
- `profiles/`: raw CPU and heap pprof files.
