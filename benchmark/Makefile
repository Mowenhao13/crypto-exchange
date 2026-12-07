.PHONY: test test-race list perf-smoke perf-full bench-move build

GOMAXPROCS ?= 6

test:
	go test ./...

test-race:
	go test -race ./...

list:
	go run ./cmd/perfbench -list

perf-smoke:
	BENCH_SCALE=smoke GOMAXPROCS=$(GOMAXPROCS) go test -tags=perf -v -timeout=30m ./exchangecore

perf-full:
	BENCH_SCALE=full GOMAXPROCS=$(GOMAXPROCS) go test -tags=perf -v -timeout=24h ./exchangecore

bench-move:
	GOMAXPROCS=1 go test -run '^$$' -bench '^BenchmarkMoveCommand$$' -benchmem -count=1 ./exchangecore

build:
	go build -o bin/perfbench ./cmd/perfbench
