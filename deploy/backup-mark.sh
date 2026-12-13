#!/bin/sh
set -eu

dir=${TETRAL_BACKUP_METRICS_DIR:-/var/lib/prometheus/node-exporter}
file=$dir/tetral_backup.prom
now=$(date +%s)
last=$(sed -n 's/^tetral_backup_last_success_timestamp_seconds //p' "$file" 2>/dev/null || true)
succeeded=0
if [ "${SERVICE_RESULT:-}" = success ]; then
  succeeded=1
  last=$now
fi
{
  echo "tetral_backup_last_run_timestamp_seconds $now"
  echo "tetral_backup_last_run_succeeded $succeeded"
  if [ -n "$last" ]; then
    echo "tetral_backup_last_success_timestamp_seconds $last"
  fi
} > "$file.tmp"
mv "$file.tmp" "$file"
