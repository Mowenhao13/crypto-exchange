# Order pool MPSC design validation - 2026-12-01

## Scope

- Branch: `feat/orderpool-mpsc-design`
- Base commit: `415248b`
- Environment: 32 logical QEMU vCPUs, 62 GiB RAM, Go 1.26.11, Linux 7.0.
- Change: documentation correction only.
- Decision: keep the existing sharded LIFO `OrderPool`; use bounded MPSC for
  future cross-goroutine returns. Workiva MPMC `queue.RingBuffer` is rejected.

No production code changed after restoring the pre-experiment pool. A previous
uncommitted Workiva experiment was moved outside the repository to:

```text
/tmp/orderpool-workiva-ringbuffer-experiment-20261201
```

## Correctness

- `go test -v -race ./...`: 25 tests pass, no races, no crashes.
- Elapsed: 5.96 s; MaxRSS: 194,808 KiB.
- Minor/major page faults: 158,370 / 4.
- `go vet ./...`: pass.
- `make build`: pass.

## Current LIFO pool benchmark

Steady benchmark at 64 parallel executors:

| Pool | ns/op range | B/op | allocs/op |
|---|---:|---:|---:|
| sharded LIFO `OrderPool` | 10.25 - 11.01 | 0 | 0 |
| `sync.Pool` | 2.31 - 2.80 | 0 | 0 |

Forced-GC stress with 64 workers, 1024 in-flight orders per worker, 1000 waves,
and GC every 20 ms:

| Metric | LIFO `OrderPool` | sync.Pool |
|---|---:|---:|
| Throughput | 46.50M op/s | 19.94M op/s |
| runtime mallocs/op | 0.000006 | 0.001279 |
| TotalAlloc | 0.263 MiB | 105.277 MiB |
| p50 | 0.105 us | 0.325 us |
| p99 | 0.470 us | 5.884 us |
| p999 | 6.253 us | 16.630 us |
| max | 56.153 ms | 203.799 ms |
| VmRSS / VmHWM | 24,384 / 24,384 KiB | 23,436 / 33,888 KiB |
| minor page faults | 4,300 | 12,677 |
| heap fragmentation proxy | 7.18% | 35.43% |

The current LIFO implementation remains allocation-free and has materially
better p99/p999 and fragmentation behavior than `sync.Pool`.

## MPSC design conclusion

- Object acquisition stays on the sequencer's owner-local LIFO fast path.
- Cross-goroutine completion sends release intents to a bounded MPSC queue.
- Only the sequencer drains the MPSC queue and returns slots to LIFO.
- Object reuse and matching order remain serialized by one writer.
- MPMC is rejected because multiple consumers can introduce non-deterministic
  handoff/reuse and add unnecessary CAS contention.

The MPSC path is not implemented yet, so no MPSC performance number is claimed.
Its future benchmark must measure producer count, queue full/backpressure,
batch drain size, p99/p999 enqueue latency, and sequencer latency impact.

## Logs

- `race-tests.log`: full race test and process metrics.
- `benchmem.log`: current LIFO and sync.Pool steady benchmark.
- `custom-stress.log`: current LIFO forced-GC stress.
- `sync-stress.log`: sync.Pool control.
- `environment.log`: branch, commit, Go, CPU, memory.
- `go-vet.log`, `build.log`: vet and build evidence.
