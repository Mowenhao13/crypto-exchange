# Porcupine dependency test

- Date: 2026-12-02 CST
- Go: go1.26.11 linux/amd64
- Host: 32 vCPU, 62 GiB RAM
- Dependency: `github.com/anishathalye/porcupine v1.3.1`
- Command: `GODEBUG=gctrace=1 go test -race -count=1 ./...`

## Result

All packages passed. No data race, panic, or crash was detected. `go mod verify`
also passed.

Porcupine is currently an indirect dependency because no test imports it yet.
After the first linearizability test imports it, `go mod tidy` will promote it
to the direct dependency block.

## Resource metrics

| Metric | Value |
| --- | ---: |
| Wall time | 14.22 s |
| CPU utilization | 365% |
| User CPU time | 49.06 s |
| System CPU time | 2.96 s |
| Maximum RSS | 209,700 KiB |
| Major page faults | 87 |
| Minor page faults | 287,780 |
| Voluntary context switches | 43,936 |
| Involuntary context switches | 3,668 |
| Swap usage | 0 |
| Exit status | 0 |

## GC and performance notes

- The GC trace contains 233 GC records across concurrently running package
  test processes.
- Per-process heap peaks observed in the trace were approximately 51 MiB, with
  live heap around 27 MiB at the corresponding peak.
- Reported GC CPU was generally 0-4%, with no sustained growth or instability.
- The slowest packages were `internal/gateway/http` (12.874 s) and
  `internal/user` (10.852 s), consistent with the previous race-test run.
- Porcupine is not linked by current tests or application binaries, so it does
  not alter runtime performance in this run. Small differences from the
  previous run are test-suite timing variance.

## Artifacts

- `race-tests.log`: test output and GC trace
- `resource-usage.log`: `/usr/bin/time -v` resource measurements
