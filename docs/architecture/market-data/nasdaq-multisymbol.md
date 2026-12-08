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
