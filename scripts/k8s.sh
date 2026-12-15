#!/usr/bin/env bash
# Build images, create (or reuse) a kind cluster "eventflow", deploy, wait until Ready.
#   scripts/k8s.sh          deploy / redeploy
#   scripts/k8s.sh delete   delete the cluster
# Your current kubectl context is restored afterwards (kind would otherwise switch it).
set -euo pipefail; cd "$(dirname "$0")/.."
CTX=kind-eventflow; K="kubectl --context $CTX -n eventflow"
PREV=$(kubectl config current-context 2>/dev/null || true)
restore() { [ -n "$PREV" ] && [ "$PREV" != "$CTX" ] && kubectl config use-context "$PREV" >/dev/null || true; }
trap restore EXIT
if [ "${1:-}" = delete ]; then kind delete cluster --name eventflow; exit; fi

(cd ingestor && CGO_ENABLED=0 PATH=$PWD/../.tools/go/bin:$PATH go build -trimpath -ldflags="-s -w" -o ../bin-ingestor-linux .)
docker build -q -f docker/ingestor.Dockerfile -t eventflow-ingestor:dev . >/dev/null
docker build -q -f docker/py.Dockerfile -t eventflow-py:dev . >/dev/null
kind get clusters | grep -qx eventflow || kind create cluster --name eventflow --wait 120s
# Our images are side-loaded. Postgres/Redis/Kafka are pulled by the node from Docker Hub
# (kind load fails on multi-platform images with "content digest not found").
kind load docker-image eventflow-py:dev eventflow-ingestor:dev --name eventflow >/dev/null
kubectl --context $CTX apply -f k8s/eventflow.yaml >/dev/null
$K rollout restart deploy/api deploy/spark deploy/ingestor >/dev/null   # pick up rebuilt :dev images
for w in sts/postgres sts/kafka deploy/redis deploy/ingestor deploy/spark deploy/api; do $K rollout status $w --timeout=300s; done
$K get pods
echo "API: kubectl --context $CTX -n eventflow port-forward svc/api 18010:8010  ->  http://localhost:18010/top-wikis"
