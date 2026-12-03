.PHONY: test test-race list perf-smoke perf-full build

test:
	go test ./...

test-race:
	go test -race ./...

list:
	go run ./cmd/perfbench -list

perf-smoke:
	BENCH_SCALE=smoke GOMAXPROCS=4 go test -tags=perf -v -timeout=30m ./exchangecore

perf-full:
	BENCH_SCALE=full GOMAXPROCS=4 go test -tags=perf -v -timeout=24h ./exchangecore

build:
	go build -o bin/perfbench ./cmd/perfbench
