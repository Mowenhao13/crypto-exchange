#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
env_file="${EXCHANGE_CLICKHOUSE_ENV:-/etc/crypto-exchange/clickhouse.env}"

if [[ -f "$env_file" ]]; then
    set -a
    # shellcheck disable=SC1090
    source "$env_file"
    set +a
fi

: "${CLICKHOUSE_HOST:=127.0.0.1}"
: "${CLICKHOUSE_TCP_PORT:=9000}"
: "${CLICKHOUSE_USER:=crypto_exchange}"

if [[ -z "${CLICKHOUSE_PASSWORD:-}" ]]; then
    printf 'CLICKHOUSE_PASSWORD is required\n' >&2
    exit 1
fi

while IFS= read -r schema_file; do
    clickhouse-client \
        --host "$CLICKHOUSE_HOST" \
        --port "$CLICKHOUSE_TCP_PORT" \
        --user "$CLICKHOUSE_USER" \
        --multiquery <"$schema_file"
done < <(find "${script_dir}/schema" -maxdepth 1 -type f -name '*.sql' | sort)
