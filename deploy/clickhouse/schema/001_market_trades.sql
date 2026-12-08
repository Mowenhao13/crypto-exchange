CREATE DATABASE IF NOT EXISTS crypto_exchange;

CREATE TABLE IF NOT EXISTS crypto_exchange.market_trades
(
    trade_id UInt64 CODEC(Delta, ZSTD(1)),
    symbol LowCardinality(String),
    price_ticks Int64 CODEC(Delta, ZSTD(1)),
    qty_lots Int64 CODEC(Delta, ZSTD(1)),
    quote_units Decimal(38, 0) CODEC(ZSTD(1)),
    price_scale UInt8,
    qty_scale UInt8,
    quote_scale UInt8,
    scale_version UInt32,
    maker_order_id UInt64 CODEC(Delta, ZSTD(1)),
    taker_order_id UInt64 CODEC(Delta, ZSTD(1)),
    aggressor_side Enum8('BUY' = 1, 'SELL' = 2),
    created_at DateTime64(6, 'UTC') CODEC(Delta, ZSTD(1)),

    INDEX idx_market_trades_trade_id trade_id TYPE bloom_filter(0.001) GRANULARITY 4
)
ENGINE = ReplacingMergeTree
PARTITION BY (symbol, toYYYYMM(created_at))
PRIMARY KEY (symbol, created_at)
ORDER BY (symbol, created_at, trade_id)
TTL toDateTime(created_at) + INTERVAL 24 MONTH DELETE
SETTINGS index_granularity = 8192;
