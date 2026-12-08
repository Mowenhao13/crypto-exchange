ALTER TABLE user_trades
    ADD COLUMN price_ticks BIGINT NULL AFTER role,
    ADD COLUMN qty_lots BIGINT NULL AFTER price_ticks,
    ADD COLUMN quote_units DECIMAL(38, 0) NULL AFTER qty_lots,
    ADD COLUMN price_scale SMALLINT NOT NULL DEFAULT 8 AFTER quote_units,
    ADD COLUMN qty_scale SMALLINT NOT NULL DEFAULT 8 AFTER price_scale,
    ADD COLUMN quote_scale SMALLINT NOT NULL DEFAULT 6 AFTER qty_scale,
    ADD COLUMN scale_version INT NOT NULL DEFAULT 1 AFTER quote_scale;

UPDATE user_trades
SET
    price_ticks = CAST(price * 100000000 AS SIGNED),
    qty_lots = CAST(qty * 100000000 AS SIGNED),
    quote_units = CAST(quote_qty * 1000000 AS DECIMAL(38, 0))
WHERE price_ticks IS NULL;

ALTER TABLE user_trades
    MODIFY COLUMN price_ticks BIGINT NOT NULL,
    MODIFY COLUMN qty_lots BIGINT NOT NULL,
    MODIFY COLUMN quote_units DECIMAL(38, 0) NOT NULL,
    ADD CONSTRAINT chk_user_trades_price_ticks CHECK (price_ticks > 0),
    ADD CONSTRAINT chk_user_trades_qty_lots CHECK (qty_lots > 0),
    ADD CONSTRAINT chk_user_trades_quote_units CHECK (quote_units > 0),
    ADD CONSTRAINT chk_user_trades_price_scale CHECK (price_scale BETWEEN 0 AND 18),
    ADD CONSTRAINT chk_user_trades_qty_scale CHECK (qty_scale BETWEEN 0 AND 18),
    ADD CONSTRAINT chk_user_trades_quote_scale CHECK (quote_scale BETWEEN 0 AND 18),
    ADD CONSTRAINT chk_user_trades_scale_version CHECK (scale_version > 0);
