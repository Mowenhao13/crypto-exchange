build: 
	go build -o bin/exchange ./cmd/exchange

run: build
	./bin/exchange

test:
	go test -v -race ./...

test-integration-db:
	go test -v -race -tags=integration ./internal/storage/mysql

migrate:
	go run ./cmd/migrate

arch-test:
	go test ./internal/architecture

bench-pools:
	./scripts/bench-pools.sh
