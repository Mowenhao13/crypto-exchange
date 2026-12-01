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

bench-pools:
	./scripts/bench-pools.sh
