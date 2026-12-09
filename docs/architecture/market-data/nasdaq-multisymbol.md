# NASDAQ Multi-Symbol Market Model

The exchange market name is now the source of truth for the asset pair:

```text
ETH       -> ETH / USDT (legacy compatibility)
BTC       -> BTC / USDT (legacy compatibility)
AAPL-USDT -> AAPL / USDT
MSFT-USDT -> MSFT / USDT
```

`EXCHANGE_MARKETS` controls the orderbooks created at runtime. When it is
empty, the existing ETH/BTC pair remains the default for compatibility:

```text
EXCHANGE_MARKETS=AAPL-USDT,MSFT-USDT
```

The gateway and clearing consumer both parse the market name into base and
quote assets. The NASDAQ ITCH loader maps an order's stock symbol to the
configured instrument market, rather than distributing all stocks across the
ETH and BTC books.

Demo account seeding collects the base and quote assets from every configured
book, so users receive balances for AAPL/MSFT as well as USDT before replay
traffic starts.

## Full NASDAQ Symbol Set

`crypto-exchange-itchmarkets` scans the ITCH Stock Directory and emits one
canonical market per active symbol. Symbols containing characters that are not
valid account currency characters are normalized with their stock-locate suffix
to avoid collisions:

```text
crypto-exchange-itchmarkets \
  -source /var/lib/crypto-exchange/market-data/nasdaq/itch/2025-11-28/S112825-v50.txt.gz \
  -output /var/lib/crypto-exchange/nasdaq-multisymbol-soak/markets.list
```

Then start the exchange with:

```text
EXCHANGE_MARKETS=
EXCHANGE_MARKETS_FILE=/var/lib/crypto-exchange/nasdaq-multisymbol-soak/markets.list
EXCHANGE_ORDER_POOL_CAPACITY=0
EXCHANGE_SEED_MARKET_ASSETS=false
EXCHANGE_SEQUENCER_APPLY_QUEUE_DEPTH=16
EXCHANGE_SEQUENCER_SKIP_IDLE_ADVANCE=true
```

and replay with:

```text
crypto-exchange-itchreplay -all-symbols \
  -markets-file /var/lib/crypto-exchange/nasdaq-multisymbol-soak/markets.list \
  ...
```

For very large symbol sets, keep the order pool growable (`0`) and use a small
per-market sequencer apply queue. The exchange should be sharded across
processes for production-scale all-symbol replay; the file/catalog path here
removes the hardcoded two-market restriction and provides the deterministic
symbol mapping needed for sharded deployment.

## Ordered Batch Ingest

The replay path now supports ordered UDS batches, adaptive preflight workers,
ordered account reservation transactions, and sequencer batch admission. See
[Ordered Batch Ingest and Adaptive Workers](ordered-batch-ingest.md).

The production soak path now uses a static CPU-aligned partition plan instead of
1023 adaptive lanes. See
[Static NASDAQ Replay Partitions](replay-partitioning.md).
