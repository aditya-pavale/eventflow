#!/usr/bin/env bash
# Starts the stack. Every service binds to localhost only. PIDs go to run/pids for down.sh.
set -e; cd "$(dirname "$0")/.."
K=.tools/kafka_2.13-4.4.0/bin; : > run/pids
bg() { local log=$1; shift; nohup "$@" >"run/$log.log" 2>&1 & echo $! >> run/pids; }
KAFKA_HEAP_OPTS=-Xmx1g bg kafka $K/kafka-server-start.sh run/kafka.properties
mkdir -p /tmp/evpg; pg_ctl -D run/pg -o "-p 5433 -k /tmp/evpg -c listen_addresses=localhost" -l run/pg.log start
bg redis redis-server --port 6380 --bind 127.0.0.1 --dir run/redis --save ""
until $K/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1; do sleep 1; done
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic wiki.changes --partitions 6 --replication-factor 1
bg ingestor ./bin-ingestor
bg spark .venv/bin/python spark/stream.py
rm -rf run/prom-multiproc   # stale per-PID metric files from a previous run
bg api .venv/bin/uvicorn api.main:app --host 127.0.0.1 --port 8010 --workers 4 --log-level warning
bg prom .tools/prometheus-3.17.0.linux-amd64/prometheus --config.file=monitoring/prometheus.yml \
  --web.listen-address=127.0.0.1:9190 --storage.tsdb.path=run/prom
GF_PATHS_PROVISIONING=$PWD/monitoring/provisioning GF_PATHS_DATA=$PWD/run/grafana GF_PATHS_LOGS=$PWD/run/grafana-logs \
  GF_SERVER_HTTP_ADDR=127.0.0.1 GF_SERVER_HTTP_PORT=3030 GF_AUTH_ANONYMOUS_ENABLED=true GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer \
  bg grafana .tools/grafana-13.4.0/bin/grafana server --homepath .tools/grafana-13.4.0
echo "API:       http://localhost:8010/top-wikis"
echo "Dashboard: http://localhost:3030/d/eventflow"
echo "Airflow:   scripts/airflow.sh   (optional, hourly dbt marts)"
