"""API unit tests: Postgres and Redis are replaced with fakes, so no services are needed."""
import os
import tempfile

os.environ["PROMETHEUS_MULTIPROC_DIR"] = tempfile.mkdtemp()

from unittest import mock

import pytest
from fastapi.testclient import TestClient

with mock.patch("psycopg2.pool.ThreadedConnectionPool"):
    from api import main


class FakeRedis:
    def __init__(self):
        self.d = {}

    def get(self, k):
        return self.d.get(k)

    def setex(self, k, ttl, v):
        self.d[k] = v


class FakeCursor:
    description = [("wiki",), ("events",)]

    def __init__(self, log):
        self.log = log

    def execute(self, sql, params):
        self.log.append(params)

    def fetchall(self):
        return [("enwiki", 5)]

    def __enter__(self):
        return self

    def __exit__(self, *a):
        pass


@pytest.fixture
def client(monkeypatch):
    log = []
    conn = mock.Mock()
    conn.cursor.side_effect = lambda: FakeCursor(log)
    pool = mock.Mock()
    pool.getconn.return_value = conn
    monkeypatch.setattr(main, "pool", pool)
    monkeypatch.setattr(main, "r", FakeRedis())
    c = TestClient(main.app)
    c.db_log, c.pool = log, pool
    return c


def test_top_wikis_queries_then_caches(client):
    a = client.get("/top-wikis?minutes=30&limit=5")
    b = client.get("/top-wikis?minutes=30&limit=5")
    assert a.status_code == b.status_code == 200
    assert a.json() == b.json() == [{"wiki": "enwiki", "events": 5}]
    assert client.db_log == [(30, 5)]          # second call served from cache
    assert client.pool.putconn.call_count == 1  # connection returned to the pool


def test_cache_key_depends_on_params(client):
    client.get("/top-wikis?minutes=30&limit=5")
    client.get("/top-wikis?minutes=60&limit=5")
    assert client.db_log == [(30, 5), (60, 5)]


def test_timeseries_passes_wiki_as_parameter(client):
    client.get("/timeseries?wiki=enwiki';drop table x;--&minutes=10")
    assert client.db_log == [("enwiki';drop table x;--", 10)]  # bound param, not SQL


@pytest.mark.parametrize("url", ["/top-wikis?minutes=0", "/top-wikis?minutes=99999",
                                 "/top-wikis?limit=1000", "/timeseries"])
def test_rejects_bad_params(client, url):
    assert client.get(url).status_code == 422


def test_connection_returned_on_db_error(client):
    client.pool.getconn.return_value.cursor.side_effect = RuntimeError("db down")
    with pytest.raises(RuntimeError):
        client.get("/top-wikis")
    assert client.pool.putconn.call_count == 1


def test_metrics_endpoint(client):
    client.get("/health")
    r = client.get("/metrics")
    assert r.status_code == 200 and "api_request_seconds" in r.text
