# NASDAQ All-Symbol Market Catalog

The 2025-11-28 TotalView-ITCH sample was scanned end to end with
`crypto-exchange-itchmarkets`.

Command:

```text
/usr/bin/time -v crypto-exchange-itchmarkets \
  -source /var/lib/crypto-exchange/market-data/nasdaq/itch/2025-11-28/S112825-v50.txt.gz \
  -output /tmp/nasdaq-all-markets.list
```

Result:

```text
active symbols with Add Order messages: 12,056
stock-directory symbols: 12,076
elapsed: 3m24.92s
user CPU: 195.10s
system CPU: 4.96s
maximum RSS: 10,076 KiB
swap: 0
```

The generated list contains one canonical `SYMBOL-USDT` market per active
stock. Symbols with characters that are not valid account currency characters
receive a deterministic stock-locate suffix, for example:

```text
AAPL-USDT
MSFT-USDT
AAM__14-USDT
BRK_B_72-USDT
```

## Resource Boundary

The catalog and market model support all 12,056 symbols, but running every
symbol in one exchange process remains a distributed-deployment concern:

- each active market creates an orderbook and sequencer worker;
- snapshots and local outboxes are currently per market;
- market-data, clearing, and Kafka fan-out also scale with markets.

For all-symbol replay, configure a growable order pool and low per-market queue
size:

```text
EXCHANGE_ORDER_POOL_CAPACITY=0
EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH=16
EXCHANGE_SEQUENCER_SKIP_IDLE_ADVANCE=true
```

Production all-symbol replay should shard market ranges across exchange
processes. The scanner emits a deterministic list that can be split by line
range without changing symbol-to-market mapping.

## Validation

```text
go test ./...
go test -race -count=1 ./...
```

Both passed before the full ITCH catalog scan.
