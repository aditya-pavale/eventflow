#!/usr/bin/env bash
# Restart only the API (e.g. for the metrics A/B test): API_METRICS=0|1 scripts/restart_api.sh
# Keeps run/pids accurate so down.sh still stops it.
set -e; cd "$(dirname "$0")/.."
OLD=$(while read -r p; do [ "$(ps -o comm= -p "$p" 2>/dev/null)" = uvicorn ] && echo "$p"; done < run/pids || true)
[ -n "$OLD" ] && kill "$OLD" && sed -i "/^$OLD\$/d" run/pids
while ss -ltn | grep -q "127.0.0.1:8010 "; do sleep 0.5; done
rm -rf run/prom-multiproc
nohup .venv/bin/uvicorn api.main:app --host 127.0.0.1 --port 8010 --workers 4 --log-level warning >run/api.log 2>&1 &
echo $! >> run/pids
until curl -s localhost:8010/health >/dev/null; do sleep 0.5; done
echo "api restarted (API_METRICS=${API_METRICS:-1})"
