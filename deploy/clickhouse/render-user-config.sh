#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
output="${1:-/tmp/99-crypto-exchange.xml}"

if [[ -z "${CLICKHOUSE_PASSWORD:-}" ]]; then
    printf 'CLICKHOUSE_PASSWORD is required\n' >&2
    exit 1
fi

password_sha256_hex="$(
    printf '%s' "$CLICKHOUSE_PASSWORD" |
        sha256sum |
        awk '{print $1}'
)"

umask 077
sed "s/__PASSWORD_SHA256_HEX__/${password_sha256_hex}/" \
    "${script_dir}/users.d/99-crypto-exchange.xml.template" >"$output"

printf 'rendered ClickHouse user config: %s\n' "$output"
