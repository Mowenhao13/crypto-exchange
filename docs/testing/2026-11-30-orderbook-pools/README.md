# Orderbook and order pool test run - 2026-11-30

## Scope

- Branch: `feat/orderbook-core`
- Worktree: `/home/halllo-max/projects/crypto-exchange-worktrees/orderbook-core`
- Base commit: `0675e68`
- Change: intrusive FIFO price levels, price treap, cached volumes, crossing limit
  matching, deterministic invariants, custom `OrderPool`, `sync.Pool` baseline,
  and long-tail/system-metric tooling.
- Environment: 32 logical QEMU vCPUs, 62 GiB RAM, Go 1.22.2, Linux 7.0.

## Commands

```sh
cd source/backend-final
./scripts/bench-pools.sh
```

The script writes all raw command output in this directory.

## Correctness

- `go test -v -race ./...`: 16 tests pass, no race reports, no crashes.
- Elapsed: 2.47 s with cold compile cache; MaxRSS: 73,628 KiB.
- Minor/major page faults: 104,533 / 9.
- `go vet ./...`: pass.
- `make build`: pass.
- Randomized 10,000-operation book test checks treap order, FIFO boundaries,
  cached volume, order indexes, empty-level cleanup, and uncrossed best prices.

## Allocation and latency

Parameters for the GC stress run: 64 workers, 1,024 in-flight orders per
worker, 1,000 waves, forced GC every 20 ms.

| Metric | custom pool | sync.Pool |
|---|---:|---:|
| Throughput | 37.10M op/s | 18.61M op/s |
| runtime mallocs/op | 0.000003 | 0.002460 |
| TotalAlloc | 0.168 MiB | 210.739 MiB |
| p99 | 1.669 us | 7.360 us |
| p999 | 4.863 us | 26.241 us |
| max | 37.553 ms | 54.017 ms |
| forced GC | 58 | 95 |
| GC pause total | 52.294 ms | 178.891 ms |
| VmRSS / VmHWM | 22,272 / 22,272 KiB | 23,824 / 32,348 KiB |
| minor page faults | 3,832 | 13,352 |
| heap fragmentation proxy | 5.49% | 34.28% |

Steady `go test -benchmem` without GC eviction produces 0 allocs/op for both.
At 64-way parallelism, `sync.Pool` is faster in that narrow case (1.78-1.88
ns/op versus 13.48-13.91 ns/op for the custom pool). The ranking reverses under
many in-flight objects and forced GC, which is the relevant order-book model.

## Allocation-rate calibration

The `raw` 64-worker run allocated one new `Order` per operation:

- Throughput: 20.67M op/s.
- Allocation rate: 1,893 MB/s.
- TotalAlloc: 1,200 MiB.
- VmRSS / VmHWM: 134 MiB / 166 MiB.

The single-writer price-index benchmark scales from about 1.09 us/op at 100
levels to 1.84 us/op at 65,536 levels while cancelling and recreating one
level per operation.

This confirms the machine exceeds the requested 100 MB/s to 1 GB/s allocation
regime; the custom pool's near-zero rate is reuse rather than a load-generation
limitation.

## Memory and cache analysis

- `strace -f -c`: custom used 49 `mmap` and 2 `madvise`; `sync.Pool` used
  51 `mmap` and 110 `madvise`.
- `perf stat` software events succeeded and are stored in `perf-software-*.log`.
- Hardware `cache-references`, `cache-misses`, `L1-dcache-*`, and `LLC-*` are
  unsupported by this KVM.
- `tezc/goperf` reports `perfEventOpen : no such file or directory`.
- No hardware cache-miss number is fabricated. Locality evidence is limited to
  contiguous fixed slots, cache-line padding, page faults, RSS, and GC behavior.

## Bottlenecks and crashes

- No crashes, deadlocks, or race reports were observed.
- Forced GC still creates millisecond-class max spikes even with the custom
  pool. Pooling removes reallocation pressure, not runtime STW entirely.
- `Trades` and `[]Match` remain allocation surfaces outside this pool benchmark.
- Current order-book mutex is transitional and must be removed after sequencer
  ownership is introduced.

## Log index

- `race-tests.log`: full race test log and process metrics.
- `go-vet.log`: vet output.
- `benchmem.log`: three runs at `-cpu=8,32,64`.
- `orderbook-index.log`: single-writer price-level index scaling from 100 to
  65,536 levels.
- `custom-stress.log`, `sync-stress.log`: forced-GC latency and GC traces.
- `raw-heap-pressure.log`: high allocation-rate calibration.
- `perf-software-custom.log`, `perf-software-sync.log`: software counters.
- `perf-cache-custom.log`: unsupported hardware-cache event output.
- `goperf-custom.log`, `goperf-sync.log`: goperf attempts.
- `strace-memory-custom.log`, `strace-memory-sync.log`: memory syscall summaries.
