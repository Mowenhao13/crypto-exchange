ALTER TABLE crypto_exchange.market_trades
    ADD COLUMN IF NOT EXISTS price_ticks Int64 CODEC(Delta, ZSTD(1)) AFTER symbol,
    ADD COLUMN IF NOT EXISTS qty_lots Int64 CODEC(Delta, ZSTD(1)) AFTER price_ticks,
    ADD COLUMN IF NOT EXISTS quote_units Decimal(38, 0) DEFAULT 0,
    ADD COLUMN IF NOT EXISTS price_scale UInt8,
    ADD COLUMN IF NOT EXISTS qty_scale UInt8,
    ADD COLUMN IF NOT EXISTS quote_scale UInt8,
    ADD COLUMN IF NOT EXISTS scale_version UInt32;
