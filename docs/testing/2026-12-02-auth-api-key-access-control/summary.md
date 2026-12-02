# Auth / API Key / Permissions / Frozen User Test Summary

## Scope

- Password login and HS256 JWT verification.
- API key create, list, authenticate, revoke, one-time secret exposure, and
  SHA-256 digest storage.
- Account/order permission enforcement.
- Funding route authentication, ownership checks, and withdrawal scope.
- Authenticated principal ownership checks.
- Immediate rejection of frozen users for both JWT and API keys.
- MySQL migration and query-plan verification for API keys.

## Environment

See `environment.log`.

- Linux amd64, Go toolchain recorded in the log.
- 4 effective benchmark processors.
- MySQL 8 on `127.0.0.1:3306`.
- Benchmarks were run on a QEMU virtual CPU without assuming hardware SHA
  acceleration.

## Results

### Full race suite

Command:

```sh
go test -race -count=1 -v ./...
```

- Result: PASS.
- Wall time: 52.35 s.
- CPU utilization: 224%.
- Maximum RSS: 240,952 KiB.
- No race reports, crashes, or deadlocks.
- Log: `race-tests.log`.

### MySQL integration suite

Command:

```sh
go test -race -tags=integration -count=1 -v ./internal/storage/mysql
```

- Result: PASS.
- Wall time: 16.03 s.
- CPU utilization: 81%.
- Maximum RSS: 147,476 KiB.
- Includes the merged deposit/withdrawal state-machine tests.
- API key primary-key lookup uses `PRIMARY`.
- API key owner/list query uses `idx_api_keys_user_created`.
- API key IDs use the case-sensitive `ascii_bin` collation.
- Log: `mysql-integration-race.log`.

### Authentication benchmarks

Command profile:

```sh
GOMAXPROCS=4 go test -run '^$' \
  -bench '^BenchmarkAuthenticate' \
  -benchtime=2s \
  -benchmem \
  ./internal/auth
```

| Benchmark | Latency | Allocations |
| --- | ---: | ---: |
| JWT session, serial | 17,974 ns/op | 3,768 B/op, 53 allocs/op |
| JWT session, parallel | 5,977 ns/op | 3,768 B/op, 53 allocs/op |
| API key, serial | 1,034 ns/op | 64 B/op, 2 allocs/op |
| API key, parallel | 352.7 ns/op | 64 B/op, 2 allocs/op |

Benchmark wall time was 12.88 s with a 12,960 KiB maximum RSS. Heap stayed
around 1-4 MiB during the run; GC completed normally and no swap was used.

Profiles:

- `profiles/auth-cpu.pprof`
- `profiles/auth-mem.pprof`
- `profiles/auth-cpu-top.txt`
- `profiles/auth-alloc-space-top.txt`
- `profiles/auth-inuse-space-top.txt`
- `gc.log`

## Performance Analysis

- The API key path is about 17.4x faster than serial JWT authentication and
  allocates about 59x fewer bytes per request. API keys should be preferred for
  machine and high-frequency trading clients; JWT remains appropriate for
  interactive sessions.
- Replacing per-request permission map construction with allocation-free
  validation reduced API key authentication from about:
  - `1,389 ns/op, 80 B/op, 3 allocs/op` to
    `1,053 ns/op, 64 B/op, 2 allocs/op`.
  - Parallel latency from `428.4 ns/op` to `332.4 ns/op`.
- JWT parsing remains the main session-auth cost due JSON allocation and HMAC
  work. Short-lived reusable tokens should be cached only after defining a
  safe invalidation model.
- SHA-256 remains the dominant API key CPU hotspot. Fast client requests still
  require hashing the presented secret before constant-time comparison. A real
  production host with SHA extensions should improve this result.
- User status is reloaded on every authenticated request. The in-memory
  benchmark excludes MySQL latency, so the next throughput bottleneck will be
  the user lookup. A bounded Redis cache with freeze-version invalidation is a
  future optimization.
- No memory-fragmentation growth was observed in the benchmark process. Live
  heap after profiling was about 513 KiB.

## Test Isolation Incident

An initial MySQL run overlapped another worktree running the same integration
suite against the shared `crypto_exchange` database. The competing `TRUNCATE`
operations produced transient foreign-key and duplicate-user failures.

- Failure evidence:
  `mysql-integration-concurrent-conflict.log`.
- Fix:
  - Integration suites now acquire a MySQL named lock for the full test process.
  - The test reset path uses one physical connection for the complete
    `FOREIGN_KEY_CHECKS` / `TRUNCATE` sequence.
  - Fresh databases are opened with multi-statement migration support.
- Verification:
  the MySQL suite passes in an isolated
  `crypto_exchange_auth_api_key_test` schema.

Parallel worktrees should still use separate test schemas. The named lock is a
safety net for legacy callers sharing the same schema.
