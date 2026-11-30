# Backend architecture test log - 2026-11-30

## Scope

- Branch: `main`
- Base commit: `0675e68`
- Change: move backend packages into `cmd/` and `internal/` without changing
  matching behavior
- Environment: Linux 7.0.0 x86_64, Go 1.22.2

## Baseline before restructure

Command:

```sh
/usr/bin/time -v go test -v -race ./...
go vet ./...
```

Result:

- 8 engine tests passed.
- Race detector reported no warnings.
- `go vet` passed.
- Wall time: 12.37 s, including compilation for the legacy package graph.
- Maximum resident set size: 88,400 KiB.
- User CPU time: 31.00 s; system CPU time: 4.99 s; 290% CPU.
- Major page faults: 6; minor page faults: 777,713.
- No crash occurred.

## After restructure

Commands:

```sh
/usr/bin/time -v go test -v -race ./...
go vet ./...
make build
go list ./...
```

Result:

- Packages found: `cmd/exchange`, `internal/engine`,
  `internal/gateway/http`, and `internal/simulator`.
- 8 engine tests passed.
- Race detector reported no warnings.
- `go vet` passed.
- `make build` produced `bin/exchange`.
- Wall time: 1.81 s with the Go build cache warm.
- Maximum resident set size: 78,560 KiB.
- User CPU time: 1.83 s; system CPU time: 0.69 s; 139% CPU.
- Major page faults: 7; minor page faults: 82,141.
- No crash occurred.

The wall-time difference is not treated as a performance improvement because
the baseline included a cold build and the final run reused compiler cache.

## Repeated GC sample

Command:

```sh
/usr/bin/time -v env GODEBUG=gctrace=1 go test -race -count=5 ./internal/engine
```

Result:

- 40 engine test executions passed with the race detector enabled.
- Test process completed 4 GC cycles.
- Live heap after those cycles progressed through approximately 4, 7, 9, and
  11 MiB; GC targets were 4, 10, 15, and 20 MiB.
- Test-process GC CPU remained at or below 2% in this short sample.
- Maximum resident set size: 74,328 KiB.
- User CPU time: 0.87 s; system CPU time: 0.47 s; 83% CPU.
- No crash or runaway memory growth was observed.

This is a smoke sample, not a load test, so it does not establish production GC
stability.

## Existing performance risks

No new hot-path behavior was introduced by this directory-only pass. The
following existing risks remain:

- `BidTotalVolume` and `AskTotalVolume` scan all price levels.
- `Bids` and `Asks` sort limits on access and are used on matching/read paths.
- Public order-book read methods do not consistently acquire the book lock.
- HTTP exchange orchestration, settlement, and wire DTOs still live in one
  gateway file.
- Prices and sizes remain `float64`; financial fixed-point types are not yet
  introduced.

No crashes were observed in this test run.
