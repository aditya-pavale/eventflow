#!/usr/bin/env bash
# Starts the whole stack in user space (no Docker/root). Tools live in .tools/.
set -e; cd "$(dirname "$0")/.."
K=.tools/kafka_2.13-4.4.0/bin; export PATH=$PWD/.tools/go/bin:$PATH
KAFKA_HEAP_OPTS=-Xmx1g nohup $K/kafka-server-start.sh run/kafka.properties >run/kafka.log 2>&1 &
mkdir -p /tmp/evpg; pg_ctl -D run/pg -o "-p 5433 -k /tmp/evpg" -l run/pg.log start
nohup redis-server --port 6380 --dir run/redis --save "" >run/redis.log 2>&1 &
sleep 10
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic wiki.changes --partitions 6 --replication-factor 1
nohup ./bin-ingestor >run/ingestor.log 2>&1 &
nohup .venv/bin/python spark/stream.py >run/spark.log 2>&1 &
nohup .venv/bin/uvicorn api.main:app --port 8010 --workers 4 --log-level warning >run/api.log 2>&1 &
nohup .tools/prometheus-3.17.0.linux-amd64/prometheus --config.file=monitoring/prometheus.yml --web.listen-address=:9190 --storage.tsdb.path=run/prom >run/prom.log 2>&1 &
(cd .tools/grafana-13.4.0 && GF_PATHS_PROVISIONING=$OLDPWD/monitoring/provisioning GF_PATHS_DATA=$OLDPWD/run/grafana GF_PATHS_LOGS=$OLDPWD/run/grafana-logs GF_SERVER_HTTP_PORT=3030 GF_AUTH_ANONYMOUS_ENABLED=true GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer nohup ./bin/grafana server --homepath . >../../run/grafana.log 2>&1 &)
echo "Dashboard: http://localhost:3030/d/eventflow"
echo "up. API: http://localhost:8010/top-wikis"
