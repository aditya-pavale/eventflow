#!/usr/bin/env bash
# One-time setup from a fresh clone. Needs: java 17+, python 3.14, postgres + redis binaries, curl.
# No root, no Docker: everything goes into .tools/, .venv/, .venv-af/ and run/.
set -euo pipefail; cd "$(dirname "$0")/.."
mkdir -p .tools run/redis
fetch() { [ -e ".tools/$2" ] || { curl -fL --retry 3 -o ".tools/$2.tgz" "$1" && tar xzf ".tools/$2.tgz" -C .tools && rm ".tools/$2.tgz"; }; }
fetch https://go.dev/dl/go1.27.5.linux-amd64.tar.gz go
fetch https://archive.apache.org/dist/kafka/4.4.0/kafka_2.13-4.4.0.tgz kafka_2.13-4.4.0
fetch https://github.com/grafana/k6/releases/download/v2.4.0/k6-v2.4.0-linux-amd64.tar.gz k6-v2.4.0-linux-amd64
fetch https://github.com/prometheus/prometheus/releases/download/v3.17.0/prometheus-3.17.0.linux-amd64.tar.gz prometheus-3.17.0.linux-amd64
fetch https://dl.grafana.com/oss/release/grafana-13.4.0.linux-amd64.tar.gz grafana-13.4.0

[ -d .venv ] || python3 -m venv .venv;       .venv/bin/python -m pip install -q -r requirements.txt
[ -d .venv-af ] || python3 -m venv .venv-af; .venv-af/bin/python -m pip install -q -r requirements-airflow.txt

(cd ingestor && PATH=$PWD/../.tools/go/bin:$PATH go build -o ../bin-ingestor .)

K=.tools/kafka_2.13-4.4.0/bin
if [ ! -f run/kafka.properties ]; then
  sed "s#LOGDIR#$PWD/run/kafka#" config/kafka.properties.tpl > run/kafka.properties
  $K/kafka-storage.sh format --standalone -t "$($K/kafka-storage.sh random-uuid)" -c run/kafka.properties
fi
if [ ! -d run/pg ]; then
  initdb -D run/pg -U ev --auth=trust >/dev/null
  mkdir -p /tmp/evpg; pg_ctl -D run/pg -o "-p 5433 -k /tmp/evpg -c listen_addresses=localhost" -l run/pg.log start
  createdb -h /tmp/evpg -p 5433 -U ev ev
  psql -q -h /tmp/evpg -p 5433 -U ev -d ev -f sql/schema.sql
  pg_ctl -D run/pg stop
fi
echo "setup done. next: scripts/up.sh"
