# Multi-symbol latency tail optimization

Date: 2026-12-08

Environment:

- Go `1.26.11`
- Linux amd64, 32 logical CPUs
- Scenario `latency_multi_symbol_medium`, full scale
- `3,000,000` benchmark commands
- Offered rate `200,000/s`, 8 warmup cycles, one measured rate
- CPU and heap profiles were enabled during measured runs

Raw logs, JSON, and profiles are stored under the gitignored
`benchmark/results/multi-symbol-latency-tail/` directory.

## Baseline

Baseline run: `baseline-full`.

| Metric | Value |
|---|---:|
| p50 | 3.051 us |
| p99 | 144.576 us |
| p99.9 | 1.859 ms |
| p99.99 | 13.644 ms |
| worst | 19.146 ms |
| CPU samples | 363.4% |

The CPU profile was dominated by `time.runtimeNow`, MPSC `TryDequeue`,
`engineWorker.run`, and non-blocking channel receive. The run reproduced the
original 10ms-scale scheduler tail.

## Changes

- Removed the per-iteration non-blocking `batchCh` probe from `engineWorker.run`.
  Batch commands now publish an atomic pending flag and wake the worker through
  `taskRing.Notify`.
- Added scheduler-aware worker wait behavior:
  - `workers < GOMAXPROCS`: fully event-driven MPSC `Wait`/`Notify`.
  - `workers >= GOMAXPROCS`: 1024-iteration handoff spin, then event-driven wait.
  - single P: short cooperative spin.
- Replaced the shared latency histogram with one local histogram per matching
  worker and merged them after completion.
- Replaced the completion channel and collector goroutine with an atomic
  completion counter and completion-failure count.
- The pacing producer yields once every 8 scheduled commands instead of
  monopolizing a P for the full run.

## Final Results

### Recommended event-driven mode: `GOMAXPROCS=6`

Three full medium runs:

| Run | p50 | p99 | p99.9 | p99.99 | worst |
|---|---:|---:|---:|---:|---:|
| 1 | 22.392 us | 66.848 us | 95.648 us | 158.400 us | 653.035 us |
| 2 | 22.216 us | 65.568 us | 101.600 us | 689.408 us | 1.189 ms |
| 3 | 22.328 us | 64.080 us | 93.344 us | 283.520 us | 1.067 ms |

Median p99.99: `283.520 us`. Median worst: `1.067 ms`.

CPU samples in run 1: `293.9%`, down from `363.4%`. The profile no longer has
high-frequency non-blocking channel receive as a hot spot. GC remained at 22
collections after the timed cycle, with total pause time `2.450 ms`; heap idle
after the run was about `789 MiB`.

### Saturated fallback: `GOMAXPROCS=4`

Three full medium runs with the handoff-spin fallback:

| Run | p50 | p99 | p99.9 | p99.99 | worst |
|---|---:|---:|---:|---:|---:|
| 1 | 3.075 us | 28.744 us | 135.360 us | 845.056 us | 1.815 ms |
| 2 | 3.147 us | 29.288 us | 221.120 us | 1.649 ms | 3.126 ms |
| 3 | 3.171 us | 30.728 us | 109.920 us | 1.160 ms | 2.126 ms |

Median p99.99: `1.160 ms`. Median worst: `2.126 ms`.

This mode keeps lower p50 latency but cannot provide the same stability as the
recommended six-P layout because producer and workers must compete for four Ps.

### Other full-scale scenarios

Both runs used `GOMAXPROCS=4` and the saturated fallback:

| Scenario | p50 | p99 | p99.9 | p99.99 | worst |
|---|---:|---:|---:|---:|---:|
| `latency_multi_symbol_large` | 3.755 us | 28.616 us | 71.200 us | 840.960 us | 1.782 ms |
| `latency_multi_symbol_huge` | 4.634 us | 29.704 us | 86.560 us | 544.000 us | 3.786 ms |

The huge scenario used about `3.8 GiB` heap before the benchmark. Runtime
reported 12 GC cycles after the timed cycle, `1.047 ms` total pause time, and no
command or validation failures.

## Rejected experiment

Pure event-driven workers at `GOMAXPROCS=4` regressed p99.99 to `69.632 ms`.
At this offered rate each worker receives a command roughly every 20 us, so an
immediate park/wake cycle for every command creates both high futex traffic and
scheduler wake latency. The 1024-iteration handoff window is therefore retained
only when workers fill all available Ps.

## Verification

Commands:

```sh
cd benchmark
go test -race ./...
cd ../source/backend-final
go test -race ./...
```

Both module-wide race runs passed. Benchmark validation reported zero command
errors, zero crossed books, and matching deterministic state hashes.
