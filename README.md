# eventflow — real-time Wikipedia change pipeline

Live stream → Kafka → Spark Structured Streaming → Postgres → cached query API, with a load test.
Runs entirely in user space (no Docker needed): `scripts/up.sh`.

```
Wikimedia SSE ──► Go ingestor ──► Kafka (6 partitions, key=wiki) ──► Spark SS (1-min windows,
  (real, ~20-60 ev/s)  lz4, acks=all                                  2-min watermark)
                                                                         │ foreachBatch upsert
                                                              Postgres ◄─┘ (PK = window,wiki,type)
                                                                 ▲
                                          FastAPI + Redis (5s TTL) ┘  /top-wikis /timeseries /metrics
```

## Quick start
```bash
scripts/setup.sh      # once: downloads Kafka/Go/k6/Prometheus/Grafana into .tools/, venvs, Kafka + Postgres init
scripts/up.sh         # pipeline + API + Prometheus + Grafana (all bound to localhost)
scripts/airflow.sh    # optional: always-on Airflow, hourly dbt marts
scripts/down.sh       # stops exactly what the scripts started
```
Tests: `.venv/bin/python -m pytest tests` (9, no services needed) · `cd ingestor && go test ./...` (3) · `cd dbt && ../.venv/bin/dbt build --profiles-dir .` (4 data tests)

## Measured results (this laptop, 12 cores, everything on one machine)
| Test | Result |
|---|---|
| Ingestor → Kafka, synthetic load (`-synthetic-rate 20000`, acks=all, lz4) | ~20,000 events/s sustained, ~500k records in 25 s |
| API, k6 ramp 200→2000 req/s, 45 s, ~54k requests, Redis cache, idle laptop, no metrics | p95 3.1 ms, 0% errors |
| Same test, full stack running (Spark, Kafka, Prometheus, Grafana), metrics **off** / **on** (2 runs each, `API_METRICS=0/1`) | p95 14.0 / 14.6 ms off vs 24.3 / 27.5 ms on, 0% errors |
| Mid-batch crash: `scripts/crash_test.sh` kill -9s Spark (Python + JVM) while a batch is planned but uncommitted, restarts it, and compares against a no-crash run of the same 600k events | Identical output: 590 rows / 411,646 events in both runs, **0 differing rows**. On restart Spark replayed the uncommitted batch (batch 1), and the idempotent upsert absorbed it. Passed on both runs (592 rows on an earlier manual run). |

What the latency numbers mean: running the rest of the stack on the same laptop roughly quadruples API p95 (3 → 14 ms), and per-request Prometheus histograms in multiprocess mode add another ~10–13 ms on top. An earlier, noisier run of the instrumented API reached 47–104 ms; the A/B above is the controlled measurement.

## Batch layer
`dbt/` builds two marts (`wiki_hourly`, `wiki_leaderboard`) from the Spark output with 4 tests (6/6 pass).
`airflow/dags/eventflow_marts.py` runs hourly: freshness check on the sink (fails if no window in the last 15 min), then `dbt build`. `scripts/airflow.sh` runs Airflow 3 always-on (scheduler, DAG processor, UI on localhost:8081); verified: the scheduler created and ran the hourly `scheduled__` run on its own (success), alongside a manual trigger (success).

## Dashboard
![Grafana dashboard](docs/dashboard.jpg)

Grafana (port 3030) reads Prometheus (port 9190), which scrapes the ingestor and the API every 5 s.

## Honest limits
- **Late data is dropped.** Spark uses a 2-minute watermark. Events arriving more than 2 minutes behind the newest event seen are discarded. In the crash test (timestamps spread over 50 min, random order) this dropped 188,354 (31%) of 600,000 events, identically in both runs. On live Wikimedia data it is negligible: replaying 135,307 real events in Kafka arrival order, 6 (0.004%) arrived more than 2 minutes behind the newest event seen. Event-time → Kafka delay was p50 1 s, p99 7 s, p99.9 45 s. (Spark advances the watermark per micro-batch, so its actual drop is at most this.)
- The ingestor resumes the Wikimedia stream with `Last-Event-ID` after a disconnect; a reconnect longer than the server's retention would still lose events.
- One machine, single Kafka broker (replication factor 1), so "exactly-once" means idempotent upsert + checkpointed offsets, not a multi-node guarantee.
- Real traffic is Wikimedia's public stream (tens of events/s). The 20k/s figure is synthetic and written to a separate topic (`wiki.synthetic`); it measures ingest-to-Kafka only, not Spark.
- API is Python (FastAPI), the ingestor is Go. Kubernetes runs on a local kind cluster, not a cloud provider.
- Load test hit its 2000 req/s target without saturating, so the real ceiling is unknown.

## Kubernetes (kind)
`scripts/k8s.sh` builds two images, creates a local kind cluster `eventflow`, and deploys `k8s/eventflow.yaml`:
Kafka (KRaft) and Postgres as StatefulSets with persistent volumes, Redis, the ingestor (topic created by an init container),
Spark (Recreate strategy, checkpoint on a PVC) and the API (2 replicas, readiness/liveness probes). `scripts/k8s.sh delete` removes it.

Verified in the cluster:
- Live data flows end to end: ingestor ~40 events/s, 0 failed; Spark batches; API answers through `port-forward`.
- Spark pod **force-deleted** (`--grace-period=0 --force`) and rescheduled: with the stream paused, all 495 (window, wiki, type) rows in Postgres matched a count straight from Kafka. The only difference was one event Wikimedia emitted with a 2023 timestamp, correctly rejected by the watermark.
- API starts with 0 restarts even when Postgres is down (lazy connection pool); before that fix it crash-looped until Postgres was up.
- `scripts/k8s.sh` deploys from scratch (cluster delete → create) — verified: delete → create → all 7 pods Running with 0 restarts in one run, data flowing.
- Ingestor and Spark use the `Recreate` strategy: a rolling update would briefly run two SSE readers (duplicate events) or two Spark drivers on one checkpoint. (Caught when a rolling restart showed two ingestor pods at once.)

Not in the cluster: Prometheus/Grafana and Airflow (they run in the local stack only). Local demo cluster, not a cloud deployment; Postgres uses trust auth inside the cluster network.

## Layout
`ingestor/` Go (+ tests) · `spark/stream.py` · `api/main.py` · `tests/` (API) · `sql/schema.sql` · `config/` (Kafka) · `loadtest/api.js` (k6) · `dbt/` · `airflow/dags/` · `monitoring/` (Prometheus + Grafana) · `docker/` · `k8s/` · `scripts/` (setup, up, down, airflow, crash_test, restart_api, k8s)
