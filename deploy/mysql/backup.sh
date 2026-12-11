#!/usr/bin/env bash
set -euo pipefail

umask 077

backup_dir="${MYSQL_BACKUP_DIR:-/data/crypto-exchange-data/backups/mysql}"
database="${MYSQL_BACKUP_DATABASE:-crypto_exchange}"
retention_days="${MYSQL_BACKUP_RETENTION_DAYS:-7}"
timestamp="$(date -u +%Y%m%dT%H%M%SZ)"
temporary_file="${backup_dir}/.${database}-${timestamp}.sql.gz"
backup_file="${backup_dir}/${database}-${timestamp}.sql.gz"

install -d -m 0700 "$backup_dir"

mysqldump \
  --single-transaction \
  --quick \
  --routines \
  --events \
  --triggers \
  --set-gtid-purged=OFF \
  --source-data=2 \
  "$database" | gzip -9 >"$temporary_file"

mv "$temporary_file" "$backup_file"
find "$backup_dir" -type f -name "${database}-*.sql.gz" -mtime "+${retention_days}" -delete

printf 'backup written: %s\n' "$backup_file"
