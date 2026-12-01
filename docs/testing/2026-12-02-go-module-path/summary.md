# Go module path migration test

- Date: 2026-12-02 00:34 CST
- Go: go1.26.11 linux/amd64
- Host: 32 vCPU, 62 GiB RAM
- Change: `github.com/anthdm/crypto-exchange` -> `github.com/Mowenhao13/crypto-exchange/source/backend-final`
- Command: `GODEBUG=gctrace=1 go test -race -count=1 ./...`

## Result

All packages passed. No data race, panic, or crash was detected. Packages without
tests were reported by `go test` as `[no test files]`.

## Resource metrics

| Metric | Value |
| --- | ---: |
| Wall time | 16.06 s |
| CPU utilization | 392% |
| User CPU time | 57.68 s |
| System CPU time | 5.30 s |
| Maximum RSS | 205,040 KiB |
| Major page faults | 81 |
| Minor page faults | 613,745 |
| Voluntary context switches | 72,707 |
| Involuntary context switches | 1,433 |
| Swap usage | 0 |
| Exit status | 0 |

## GC and performance notes

- The GC trace contains 304 GC records across concurrently running package test
  processes, so the line count is not an aggregate GC count for one process.
- Per-process heap peaks observed in the trace were approximately 46 MiB, with
  live heap around 27 MiB at the corresponding peak.
- Early GC CPU percentages reached about 9% in short startup phases. During the
  steady test phase, reported GC CPU was generally 0-2%.
- No memory growth trend or crash was observed during this test.
- The slowest packages were `internal/gateway/http` (12.477 s) and
  `internal/user` (10.687 s). These timings reflect integration tests and
  password hashing, not a performance regression from the module rename.
- This change only replaces Go import paths. It does not alter runtime logic,
  matching behavior, indexes, or allocation strategy.

## Artifacts

- `race-tests.log`: test output and GC trace
- `resource-usage.log`: `/usr/bin/time -v` resource measurements
