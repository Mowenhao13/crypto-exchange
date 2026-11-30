#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
backend="$repo_root/source/backend-final"
out_dir="$repo_root/docs/testing/2026-11-30-orderbook-pools"

mkdir -p "$out_dir"
cd "$backend"

{
	printf 'date=%s\n' "$(date --iso-8601=seconds)"
	printf 'branch=%s\n' "$(git branch --show-current)"
	printf 'commit=%s\n' "$(git rev-parse HEAD)"
	printf 'go_version=%s\n' "$(go version)"
	printf 'kernel=%s\n' "$(uname -srmo)"
	printf 'cpu=%s\n' "$(lscpu | sed -n 's/^Model name:[[:space:]]*//p')"
	printf 'logical_cpus=%s\n' "$(nproc)"
	printf 'perf_event_paranoid=%s\n' "$(cat /proc/sys/kernel/perf_event_paranoid)"
	free -h
} >"$out_dir/environment.log" 2>&1

/usr/bin/time -v go test -v -race ./... >"$out_dir/race-tests.log" 2>&1
go vet ./... >"$out_dir/go-vet.log" 2>&1

GOMAXPROCS=64 go test ./internal/engine \
	-run '^$' \
	-bench 'Benchmark(OrderPool|SyncOrderPool)Parallel' \
	-benchmem \
	-benchtime=2s \
	-count=3 \
	-cpu=8,32,64 >"$out_dir/benchmem.log" 2>&1

GOMAXPROCS=1 go test ./internal/engine \
	-run '^$' \
	-bench 'BenchmarkOrderbookPriceLevelIndex' \
	-benchmem \
	-benchtime=2s \
	-count=3 >"$out_dir/orderbook-index.log" 2>&1

go build -o bin/poolbench ./cmd/poolbench

for mode in custom sync; do
	/usr/bin/time -v env GOMAXPROCS=64 GODEBUG=gctrace=1 \
		./bin/poolbench \
		-mode "$mode" \
		-workers 64 \
		-iterations 1000 \
		-in-flight 1024 \
		-gc-every 20ms \
		-sample-every 64 \
		>"$out_dir/${mode}-stress.log" 2>&1
done

/usr/bin/time -v env GOMAXPROCS=64 GODEBUG=gctrace=1 \
	./bin/poolbench \
	-mode raw \
	-workers 64 \
	-iterations 200 \
	-in-flight 1024 \
	-gc-every 20ms \
	-sample-every 64 \
	>"$out_dir/raw-heap-pressure.log" 2>&1

sudo -n perf stat \
	-e task-clock,context-switches,cpu-migrations,page-faults \
	./bin/poolbench -mode custom -workers 64 -iterations 200 -in-flight 1024 -sample-every 64 \
	>"$out_dir/perf-software-custom.log" 2>&1 || true

sudo -n perf stat \
	-e task-clock,context-switches,cpu-migrations,page-faults \
	./bin/poolbench -mode sync -workers 64 -iterations 200 -in-flight 1024 -sample-every 64 \
	>"$out_dir/perf-software-sync.log" 2>&1 || true

sudo -n perf stat \
	-e cache-references,cache-misses,L1-dcache-loads,L1-dcache-load-misses,LLC-loads,LLC-load-misses \
	./bin/poolbench -mode custom -workers 64 -iterations 200 -in-flight 1024 -sample-every 64 \
	>"$out_dir/perf-cache-custom.log" 2>&1 || true

strace -f -c \
	-e trace=mmap,munmap,brk,madvise \
	./bin/poolbench -mode custom -workers 64 -iterations 200 -in-flight 1024 -sample-every 64 \
	>"$out_dir/strace-memory-custom.log" 2>&1 || true

strace -f -c \
	-e trace=mmap,munmap,brk,madvise \
	./bin/poolbench -mode sync -workers 64 -iterations 200 -in-flight 1024 -sample-every 64 \
	>"$out_dir/strace-memory-sync.log" 2>&1 || true

sudo -n env GOMAXPROCS=64 GODEBUG=gctrace=1 \
	./bin/poolbench \
	-mode custom \
	-workers 64 \
	-iterations 200 \
	-in-flight 1024 \
	-gc-every 20ms \
	-sample-every 64 \
	-cache-counters \
	-cache-events cache-misses,L1D-read-miss,LL-read-miss \
	>"$out_dir/goperf-custom.log" 2>&1 || true

sudo -n env GOMAXPROCS=64 GODEBUG=gctrace=1 \
	./bin/poolbench \
	-mode sync \
	-workers 64 \
	-iterations 200 \
	-in-flight 1024 \
	-gc-every 20ms \
	-sample-every 64 \
	-cache-counters \
	-cache-events cache-misses,L1D-read-miss,LL-read-miss \
	>"$out_dir/goperf-sync.log" 2>&1 || true

printf 'benchmark logs: %s\n' "$out_dir"
