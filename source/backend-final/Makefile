build: 
	go build -o bin/exchange ./cmd/exchange

run: build
	./bin/exchange

test:
	go test -v -race ./...

test-persistence:
	go test -v -race ./internal/persistence/...

bench-persistence:
	go test -run '^$$' -bench 'Benchmark(GroupWriter|WALAppendBatch|Outbox|UnixSocket|OrderbookSnapshot|SnapshotStore|Sequencer)' -benchmem ./internal/persistence/... ./internal/engine ./internal/sequencer

test-integration-db:
	go test -v -race -tags=integration ./internal/storage/mysql

test-integration-messaging:
	go test -v -race -tags=integration \
		./internal/messaging/kafka \
		./internal/storage/clickhouse \
		./internal/storage/mysql

migrate:
	go run ./cmd/migrate

kafka-topics:
	../../deploy/kafka/topics.sh

reconcile-trades:
	go run ./cmd/tradereconcile

arch-test:
	go test ./internal/architecture

bench-pools:
	./scripts/bench-pools.sh

bench-mysql-market:
	MARKET_BENCHMARK_ROWS=$(ROWS) GOMAXPROCS=4 go test -count=1 -v \
		-run '^$$' -bench 'BenchmarkMarketTradeQueries' -benchtime=5x -benchmem \
		-tags=integration ./internal/storage/mysql

bench-clickhouse-market:
	./scripts/bench-clickhouse-market-trades.sh $(ROWS)
