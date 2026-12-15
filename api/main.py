"""Query API over the windowed aggregates, with a short Redis cache."""
import json
import os
import time

os.environ.setdefault("PROMETHEUS_MULTIPROC_DIR", "run/prom-multiproc")
os.makedirs(os.environ["PROMETHEUS_MULTIPROC_DIR"], exist_ok=True)

import psycopg2.pool
import redis
from fastapi import FastAPI, Query, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest, multiprocess

# maxconn = 40 matches the default threadpool size for sync FastAPI routes; a smaller
# pool raises PoolError (HTTP 500) when more than maxconn cache misses run at once.
# minconn = 0: connect lazily, so the API starts even if Postgres is not up yet.
pool = psycopg2.pool.ThreadedConnectionPool(
    0, 40, host=os.getenv("PGHOST", "/tmp/evpg"), port=int(os.getenv("PGPORT", 5433)), user="ev", dbname="ev")
r = redis.Redis(host=os.getenv("REDIS_HOST", "localhost"), port=int(os.getenv("REDIS_PORT", 6380)),
                decode_responses=True)
TTL = 5

HITS = Counter("api_cache_total", "cache lookups", ["result"])
LAT = Histogram("api_query_seconds", "db query latency", ["endpoint"])
REQ = Histogram("api_request_seconds", "request latency", ["path"],
                buckets=(.001, .0025, .005, .01, .025, .05, .1, .25, 1))
app = FastAPI(title="eventflow")


async def timing(request: Request, call_next):
    t = time.perf_counter()
    resp = await call_next(request)
    if request.url.path != "/metrics":
        REQ.labels(request.url.path).observe(time.perf_counter() - t)
    return resp


if os.getenv("API_METRICS", "1") == "1":
    app.middleware("http")(timing)


def cached(key: str, sql: str, params: tuple, endpoint: str):
    v = r.get(key)
    if v is not None:
        HITS.labels("hit").inc()
        return json.loads(v)
    HITS.labels("miss").inc()
    conn = pool.getconn()
    try:
        with LAT.labels(endpoint).time(), conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [d[0] for d in cur.description]
            out = [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        pool.putconn(conn)
    r.setex(key, TTL, json.dumps(out, default=str))
    return out


@app.get("/top-wikis")
def top_wikis(minutes: int = Query(60, ge=1, le=1440), limit: int = Query(10, ge=1, le=100)):
    return cached(
        f"top:{minutes}:{limit}",
        """SELECT wiki, sum(events) AS events, sum(bot_events) AS bot_events
           FROM wiki_window_counts
           WHERE window_start > now() - make_interval(mins => %s)
           GROUP BY wiki ORDER BY events DESC LIMIT %s""",
        (minutes, limit), "top_wikis")


@app.get("/timeseries")
def timeseries(wiki: str, minutes: int = Query(60, ge=1, le=1440)):
    return cached(
        f"ts:{wiki}:{minutes}",
        """SELECT window_start, sum(events) AS events
           FROM wiki_window_counts
           WHERE wiki = %s AND window_start > now() - make_interval(mins => %s)
           GROUP BY window_start ORDER BY window_start""",
        (wiki, minutes), "timeseries")


@app.get("/health")
def health():
    return {"ok": True, "ts": time.time()}


@app.get("/metrics")
def metrics():
    reg = CollectorRegistry()
    multiprocess.MultiProcessCollector(reg)
    return Response(generate_latest(reg), media_type=CONTENT_TYPE_LATEST)
