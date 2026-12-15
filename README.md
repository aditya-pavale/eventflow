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

## Measured results (this laptop, 12 cores, everything on one machine)
| Test | Result |
|---|---|
| Ingestor → Kafka, synthetic load (`-synthetic-rate 20000`, acks=all, lz4) | ~20,000 events/s sustained, ~500k records in 25 s |
| API under k6 ramp 200→2000 req/s (45 s, 54k requests, 50/50 two endpoints, Redis cache), before Prometheus instrumentation | p95 = 3.1 ms, 0% errors |
| Same test after adding per-request Prometheus histograms, with Prometheus + Grafana + Spark + Kafka all running on the same laptop | p95 = 47–104 ms across 3 runs, 0% errors (threshold of 50 ms failed in 2 of 3 runs) |
| Crash recovery: `kill -9` Spark, restart from checkpoint | Postgres total = Kafka total (7945 = 7945), no duplicates, no loss |

## Batch layer
`dbt/` builds two marts (`wiki_hourly`, `wiki_leaderboard`) from the Spark output with 4 tests (6/6 pass).
`airflow/dags/eventflow_marts.py` runs hourly: freshness check on the sink, then `dbt build`. `airflow dags test` succeeded end to end.

## Dashboard
![Grafana dashboard](docs/dashboard.jpg)

Grafana (port 3030) reads Prometheus (port 9190), which scrapes the ingestor and the API every 5 s.

## Honest limits
- Adding the metrics made the API much slower in my test (see table). I suspect the multiprocess histogram plus a loaded laptop, but I did not isolate the cause.
- One machine, single Kafka broker (replication factor 1), so "exactly-once" means idempotent upsert + checkpointed offsets, not a multi-node guarantee.
- Real traffic is Wikimedia's public stream (tens of events/s). The 20k/s figure is synthetic and written to a separate topic (`wiki.synthetic`); it measures ingest-to-Kafka only, not Spark.
- The crash test was done once, after Spark had caught up; it is not a mid-batch crash proof.
- API is Python (FastAPI), the ingestor is Go. No Kubernetes/Helm. Airflow was verified with a single `airflow dags test` run, not a long-running scheduler.
- Load test hit its 2000 req/s target without saturating, so the real ceiling is unknown.

## Layout
`ingestor/` Go · `spark/stream.py` · `api/main.py` · `sql/schema.sql` · `loadtest/api.js` (k6) · `dbt/` · `airflow/dags/` · `monitoring/` (Prometheus + Grafana) · `scripts/up.sh`
