SELECT
    database,
    table,
    engine,
    partition_key,
    primary_key,
    sorting_key
FROM system.tables
WHERE database = 'crypto_exchange'
  AND table = 'market_trades';

SELECT
    name,
    type,
    default_kind,
    default_expression
FROM system.columns
WHERE database = 'crypto_exchange'
  AND table = 'market_trades'
ORDER BY position;
