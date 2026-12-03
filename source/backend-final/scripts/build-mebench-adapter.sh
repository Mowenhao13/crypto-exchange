#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${1:-$ROOT/bin/mebenchadapter.so}"

mkdir -p "$(dirname "$OUT")"

cd "$ROOT"
CGO_ENABLED=1 go build \
  -trimpath \
  -buildmode=c-shared \
  -ldflags="-s -w" \
  -o "$OUT" \
  ./cmd/mebenchadapter

rm -f "${OUT%.so}.h"
echo "built: $OUT"
