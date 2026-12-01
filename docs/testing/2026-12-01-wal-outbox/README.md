# WAL and Outbox test run - 2026-12-01

## Scope

- Branch: `feat/wal-outbox`
- Worktree: `/home/halllo-max/projects/crypto-exchange-worktrees/wal-outbox`
- Base commit: `6dcbb829d5bed36d8b5391ed7c0a24efd396d964`
- Change: segmented binary WAL with CRC32, incomplete-tail repair, monotonic
  indexes, sparse offset checkpoints, group commit, durable command replay, and
  a persistent outbox with atomic cursor acknowledgement. Adds atomic
  orderbook snapshots, periodic capture, prefix replay, and Unix Domain Socket
  multi-source ingest into the single GroupWriter. The Gateway now routes HTTP
  place/cancel and UDS commands through one command sequencer, executes ETH and
  BTC in independent market workers, and truncates WAL segments after all
  market snapshots pass a common watermark. WAL/outbox/snapshot directories use
  non-blocking process locks, and a durable clearing consumer settles trade
  outbox records idempotently.
- Environment: 32 logical QEMU vCPUs, 62 GiB RAM, Go 1.26.11, Linux 7.0.

## Commands

```sh
cd source/backend-final

/usr/bin/time -v go test -count=1 -v -race ./...
GODEBUG=gctrace=1 /usr/bin/time -v go test -count=10 -race \
  ./internal/persistence/... ./internal/clearing ./internal/sequencer

GODEBUG=gctrace=1 /usr/bin/time -v go test -count=3 -race \
  ./internal/gateway/http -run \
  'TestExchange|TestSnapshotTruncator|TestLimitOrder|TestMatchedOrders|TestCancelPartially'

/usr/bin/time -v go test -count=2 -run '^$' \
  -bench 'Benchmark(GroupWriter|WALAppendBatch|Outbox|UnixSocket|OrderbookSnapshot|SnapshotStore|Sequencer)' \
  -benchmem -benchtime=1s ./internal/persistence/... ./internal/engine ./internal/sequencer

go vet ./...
make build
```

## Correctness

- `go test -count=1 -v -race ./...`: pass.
- Elapsed: 15.61 s.
- CPU utilization reported by `time`: 375%.
- MaxRSS: 210,144 KiB.
- Major/minor page faults: 83 / 507,849.
- No race reports, panics, deadlocks, or crashes.
- `go vet ./...` and `make build`: pass.

The persistence stress run executes all WAL, command, and outbox tests ten times
under the race detector:

| Metric | Value |
|---|---:|
| Total elapsed | 5.80 s |
| CPU utilization | 132% |
| MaxRSS | 106,408 KiB |
| Major/minor page faults | 47 / 190,878 |
| WAL test package | 5.15 s |
| Outbox test package | 2.47 s |
| Ingest test package | 2.11 s |
| Snapshot test package | 2.08 s |
| File lock test package | 1.09 s |
| Clearing test package | 1.15 s |
| Command test package | 1.83 s |
| Sequencer test package | 1.98 s |
| Race/crash reports | 0 |

After warmup, GC kept heap goals around 3-4 MB. No growth correlated with WAL
record count was observed in the test process.

Gateway integration stress (3 race-enabled repetitions):

| Metric | Value |
|---|---:|
| Total elapsed | 25.59 s |
| CPU utilization | 101% |
| MaxRSS | 205,984 KiB |
| Major/minor page faults | 16 / 90,272 |
| Gateway package elapsed | 24.38 s |
| Race/crash reports | 0 |

## Recovery coverage

- Batch append and ordered reopen.
- Segment rotation and cross-segment replay.
- Monotonic indexes across concurrent append batches.
- Sparse checkpoints rebuilt after reopen.
- Incomplete header/payload tail truncation followed by a successful append.
- CRC corruption rejection instead of unsafe truncation.
- Deterministic command replay into empty orderbooks.
- Outbox event round trip using real orderbook events.
- Cursor resume after reopen.
- Handler failure without advancing the failed record.
- Corrupt cursor rejection.
- At-least-once redelivery after a handler or cursor failure.
- Concurrent grouped append and close semantics.
- Unix Domain Socket clients converge on one GroupWriter.
- Corrupt and oversized UDS frames are rejected.
- Atomic orderbook capture and detached restore.
- Snapshot CRC corruption rejection.
- Periodic snapshot trigger.
- Restore snapshot then replay only later command WAL records.
- Snapshot and restore reject crossed books, wrong sides, duplicate IDs, and
  volume mismatches.
- WAL base metadata preserves index continuity after truncation.
- Truncation removes old segments while retaining the segment that contains
  the replay boundary.
- Gateway recovery restores snapshots, replays only remaining commands, and
  rebuilds the per-user order index.
- ETH and BTC HTTP commands execute through independent market gates.
- HTTP and UDS commands share one WAL-first command sequencer.
- Idle markets advance the global WAL watermark without mutating their books.
- Truncation uses the minimum snapshot index across all markets.
- Gateway place, cancel, UDS ingress, restart recovery, and old-segment deletion
  are covered end to end.
- Duplicate WAL/outbox/snapshot opens are rejected by process-level file locks.
- Released locks can be reacquired safely.
- UDS commands perform account reservation and synchronous settlement.
- Clearing consumer settles trade events through the account service.
- Duplicate outbox delivery does not duplicate account settlement.
- Order-state events are acknowledged without account mutation.

## Benchmarks

Group Commit:

| Workload | Latency | Alloc |
|---|---:|---:|
| Parallel group append | 77.3-86.5 us/op | 474-476 B/op, 4 allocs/op |
| WAL batch-1 | 764-851 us/op | 104 B/op, 2 allocs/op |
| WAL batch-64 | 1.20-1.55 ms/batch | 8.46 KiB/batch, 66 allocs/batch |

Batch-64 corresponds to roughly 16-26 us per record before application-level
serialization. The large difference from batch-1 confirms that group commit
amortizes filesystem synchronization.

Outbox:

| Workload | Latency | Alloc |
|---|---:|---:|
| Append batch-1 | 632-689 us/op | 328 B/op, 3 allocs/op |
| Append batch-64 | 1.16-1.53 ms/batch | 24.6 KiB/batch, 131 allocs/batch |
| Read next 64 records near tail | 118-120 us/op | 48.4 KiB/op, 401 allocs/op |

The 64-record read benchmark starts at index 9,936 in a 10,000-record outbox.
Sparse checkpoints avoid replaying all earlier segments.

Unix Domain Socket convergence:

| Workload | Latency | Alloc |
|---|---:|---:|
| Parallel UDS append | 100.7-171.7 us/op | 533 B/op, 9 allocs/op |

Each parallel client reuses one Unix socket connection. All requests still
terminate at the same GroupWriter and WAL.

Snapshot:

| Workload | Latency | Alloc |
|---|---:|---:|
| Capture 2,000 orders | 100-103 us/op | 126.8 KiB/op, 114 allocs/op |
| Restore 2,000 orders | 531-552 us/op | 351.7 KiB/op, 2,153 allocs/op |
| Encode + atomic file write, 1,000 orders | 2.75-3.02 ms/op | 49.9 KiB/op, 12 allocs/op |

Snapshot file latency is dominated by file sync and atomic rename. Capture
returns detached values and retains no internal order pointers.

Multi-market command sequencer:

| Workload | Latency | Alloc |
|---|---:|---:|
| Place + cancel command pair | 159-221 us/op | 2.37 KiB/op, 15 allocs/op |

The benchmark runs parallel submissions across ETH and BTC. Each iteration
includes command encoding, one durable WAL batch, two market applications, and
the response round trip.

## CPU and memory profile

Group Commit CPU:

- Runtime filesystem syscalls: 36.36%.
- `writeFull`: 39.39% cumulative.
- Runtime futex/scheduler paths: 7.58% and related scheduling overhead.
- CRC32 update is visible but small relative to durable writes.

Group Commit allocation:

- Request collection/queueing and payload copies dominate.
- `marshalRecord` allocates the encoded frame for each batch record.
- Per-operation allocations remain bounded at four allocations.

Snapshot CPU and allocation:

- Filesystem syscalls dominate snapshot file publication.
- CRC32 accounts for about 11% of snapshot-write CPU.
- Frame encoding dominates allocated bytes after removing the duplicate-ID map
  from snapshot encoding. Duplicate IDs are rejected by `Orderbook.Restore`.
- Engine snapshot CPU is dominated by copying FIFO orders at each price level.

Outbox read CPU:

- Filesystem syscalls: 18.94%.
- CRC32 update paths: about 7.2% combined.
- Event decode: 5.80% cumulative.
- Runtime allocation/GC paths remain visible because each payload is copied
  into an owned `Record` and decoded into a value `engine.Event`.

Outbox read allocation:

- `wal.readRecord` dominates allocated bytes because each payload receives an
  independent copy.
- `Outbox.ReadAfter` allocates the returned record slice and decoded events.
- The 64 KiB buffered reader is reused through `sync.Pool`; it does not appear
  as a per-operation allocation after warmup.

UDS CPU and allocation:

- Runtime futex/scheduler paths are the largest sampled cost, followed by socket
  syscalls. This reflects many parallel clients converging on one collector.
- Request payload copies, frame construction, GroupWriter request copies, and
  WAL frame construction dominate allocation.
- Persistent client connections remove connection setup from the hot path.

Engine snapshot allocation:

- `Limit.Orders` accounts for about 91% of allocated bytes because capture
  copies every active order into detached snapshots.
- Cost is proportional to live order count and should stay outside the matching
  critical path when possible.

Command sequencer CPU and allocation:

- Filesystem syscalls account for about 35.6% of sampled CPU.
- `command.Journal.AppendBatch` accounts for about 51.7% cumulative because the
  test performs two durable command submissions per iteration.
- WAL group commit remains the dominant path; market application is secondary.
- Request/response channels, command batching, and WAL frames dominate
  allocation. No shared market worker slices appear in allocation hotspots.

## Bottlenecks

- `fsync` and filesystem syscalls dominate write latency. This is expected for
  a durable WAL and is why Group Commit matters.
- Outbox record reads still allocate one payload buffer per record. This is
  intentional ownership: callers receive detached values.
- Segment discovery currently scans the segment directory on each replay call.
  A long-running process should cache segment metadata and invalidate it only
  on rotation.
- Cursor updates are synced once per 64 handled records. A smaller batch lowers
  redelivery volume but increases cursor I/O.
- Snapshot capture copies every active order; very large books need chunked or
  incremental snapshots.
- WAL truncation keeps the segment containing the replay boundary. Repeated
  truncation eventually removes older rotated segments, but a small prefix of
  the boundary segment remains.
- A single global command collector is the WAL ordering bottleneck. This is
  intentional; market matching can run in parallel after durable commit.
- HTTP settlement still runs synchronously after the sequencer returns and may
  dominate user-visible latency when blockchain RPC is slow.
- One process/consumer is assumed per directory; cross-process file locking is
  not implemented.
- UDS is local-machine convergence. Cross-host clients need a network collector
  with the same ordered single-writer contract.

## Log index

- `race-tests.log`: complete race suite with time and RSS metrics.
- `persistence-race-stress.log`: ten persistence race runs with GC trace.
- `gateway-sequencer-stress.log`: three Gateway/sequencer race runs with GC
  trace.
- `benchmark.log`: three benchmark repetitions.
- `profile-wal.log`, `profile-outbox.log`, `profile-snapshot.log`,
  `profile-uds.log`, `profile-engine-snapshot.log`, `profile-sequencer.log`:
  profile runs.
- `wal-cpu-top.txt`, `wal-mem-top.txt`: Group Commit profiles.
- `outbox-cpu-top.txt`, `outbox-mem-top.txt`: outbox read profiles.
- `snapshot-cpu-top.txt`, `snapshot-mem-top.txt`: snapshot file profiles.
- `uds-cpu-top.txt`, `uds-mem-top.txt`: UDS convergence profiles.
- `engine-snapshot-cpu-top.txt`, `engine-snapshot-mem-top.txt`: orderbook
  capture profiles.
- `sequencer-cpu-top.txt`, `sequencer-mem-top.txt`: multi-market command
  sequencer profiles.
- `profiles/*.pprof`: standard Go CPU and heap profiles.
- `environment.log`, `go-vet.log`, `build.log`: environment and static checks.
