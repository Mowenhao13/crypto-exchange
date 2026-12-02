#!/usr/bin/env bash
set -euo pipefail

rows="${1:-${MARKET_BENCHMARK_ROWS:-200000}}"
aggregate_iterations="${CLICKHOUSE_BENCH_AGGREGATE_ITERATIONS:-5}"
point_iterations="${CLICKHOUSE_BENCH_POINT_ITERATIONS:-20}"
env_file="${EXCHANGE_CLICKHOUSE_ENV:-/etc/crypto-exchange/clickhouse.env}"
keep_data="${KEEP_BENCHMARK_DATA:-0}"

if [[ -f "$env_file" ]]; then
    set -a
    # shellcheck disable=SC1090
    source "$env_file"
    set +a
fi

: "${CLICKHOUSE_HOST:=127.0.0.1}"
: "${CLICKHOUSE_HTTP_PORT:=8123}"
: "${CLICKHOUSE_TCP_PORT:=9000}"
: "${CLICKHOUSE_DATABASE:=crypto_exchange}"
: "${CLICKHOUSE_USER:=crypto_exchange}"

if [[ -z "${CLICKHOUSE_PASSWORD:-}" ]]; then
    printf 'CLICKHOUSE_PASSWORD is required\n' >&2
    exit 1
fi
if ! [[ "$rows" =~ ^[1-9][0-9]*$ ]]; then
    printf 'row count must be a positive integer\n' >&2
    exit 1
fi

client=(
    clickhouse-client
    --host "$CLICKHOUSE_HOST"
    --port "$CLICKHOUSE_TCP_PORT"
    --user "$CLICKHOUSE_USER"
    --password "$CLICKHOUSE_PASSWORD"
)

marker="$((rows - 1))"
query_prefix="storage_${rows}_"
printf 'ClickHouse benchmark rows=%s\n' "$rows"
printf '%s\n' '--- service before ---'
systemctl show clickhouse-server -p MemoryCurrent -p MemoryPeak -p CPUUsageNSec

"${client[@]}" --query "TRUNCATE TABLE ${CLICKHOUSE_DATABASE}.market_trades"
insert_started="$(date +%s%N)"
"${client[@]}" --query "
INSERT INTO ${CLICKHOUSE_DATABASE}.market_trades
SELECT
    number + 1,
    if(number % 2 = 0, 'BTCUSDT', 'ETHUSDT'),
    toDecimal128(100000 + number % 1000, 8),
    toDecimal128(1, 8),
    toDecimal128(100000 + number % 1000, 8),
    number * 2 + 1,
    number * 2 + 2,
    if(number % 2 = 0, 'BUY', 'SELL'),
    toDateTime64('2026-01-01 00:00:00.000000', 6, 'UTC') +
        toIntervalSecond(number % 7776000)
FROM numbers(${rows})"
insert_finished="$(date +%s%N)"
insert_ms="$(((insert_finished - insert_started) / 1000000))"
printf 'insert elapsed_ms=%s\n' "$insert_ms"

printf '%s\n' '--- row count ---'
"${client[@]}" --query "
SELECT count(), uniqExact(trade_id)
FROM ${CLICKHOUSE_DATABASE}.market_trades"

printf '%s\n' '--- aggregate benchmark ---'
clickhouse-benchmark \
    --host "$CLICKHOUSE_HOST" \
    --port "$CLICKHOUSE_TCP_PORT" \
    --user "$CLICKHOUSE_USER" \
    --password "$CLICKHOUSE_PASSWORD" \
    --query_id_prefix "$query_prefix" \
    --query "
        SELECT count(), sum(quote_qty)
        FROM ${CLICKHOUSE_DATABASE}.market_trades
        WHERE symbol = 'BTCUSDT'
          AND created_at >= '2026-01-01 00:00:00'
          AND created_at < '2026-03-01 00:00:00'" \
    --iterations "$aggregate_iterations" \
    --concurrency 4 \
    --delay 0

printf '%s\n' '--- point benchmark ---'
clickhouse-benchmark \
    --host "$CLICKHOUSE_HOST" \
    --port "$CLICKHOUSE_TCP_PORT" \
    --user "$CLICKHOUSE_USER" \
    --password "$CLICKHOUSE_PASSWORD" \
    --query_id_prefix "$query_prefix" \
    --query "
        SELECT trade_id, price, qty
        FROM ${CLICKHOUSE_DATABASE}.market_trades
        WHERE symbol = 'BTCUSDT'
          AND created_at >= '2026-01-01 00:00:00'
          AND created_at < '2026-06-01 00:00:00'
          AND trade_id = ${marker}" \
    --iterations "$point_iterations" \
    --concurrency 4 \
    --delay 0

"${client[@]}" --query "SYSTEM FLUSH LOGS"
printf '%s\n' '--- query log ---'
"${client[@]}" --query "
SELECT
    normalized_query_hash,
    any(query) AS sample_query,
    count() AS runs,
    round(avg(query_duration_ms), 3) AS avg_ms,
    round(quantile(0.95)(query_duration_ms), 3) AS p95_ms,
    round(avg(read_rows), 1) AS avg_read_rows,
    round(avg(read_bytes), 1) AS avg_read_bytes,
    round(avg(memory_usage) / 1024 / 1024, 2) AS avg_memory_mib
FROM system.query_log
WHERE event_time >= now() - INTERVAL 30 MINUTE
  AND type = 'QueryFinish'
  AND query_kind = 'Select'
  AND startsWith(query_id, '${query_prefix}')
  AND has(tables, '${CLICKHOUSE_DATABASE}.market_trades')
GROUP BY normalized_query_hash
ORDER BY runs DESC
LIMIT 10
FORMAT PrettyCompact"

printf '%s\n' '--- parts ---'
"${client[@]}" --query "
SELECT
    count() AS active_parts,
    sum(rows) AS rows,
    formatReadableSize(sum(bytes_on_disk)) AS disk
FROM system.parts
WHERE database = '${CLICKHOUSE_DATABASE}'
  AND table = 'market_trades'
  AND active
FORMAT PrettyCompact"
printf '%s\n' '--- service after ---'
systemctl show clickhouse-server -p MemoryCurrent -p MemoryPeak -p CPUUsageNSec

if [[ "$keep_data" != "1" ]]; then
    "${client[@]}" --query "TRUNCATE TABLE ${CLICKHOUSE_DATABASE}.market_trades"
fi
