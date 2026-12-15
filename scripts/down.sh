#!/usr/bin/env bash
# Stops exactly what up.sh/airflow.sh started (by recorded PID), then Postgres.
cd "$(dirname "$0")/.."
for f in run/pids run/airflow.pids; do
  [ -f $f ] && while read -r p; do pkill -TERM -P "$p" 2>/dev/null; kill "$p" 2>/dev/null; done < $f && rm $f
done
pg_ctl -D run/pg stop -m fast 2>/dev/null || true
echo stopped
