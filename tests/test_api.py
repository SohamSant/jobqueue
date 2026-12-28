import asyncio

import httpx
import pytest
import pytest_asyncio

from jobqueue import store
from jobqueue.api import app, lifespan
from jobqueue.store import Outcome

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture
async def http(dsn, redis_server, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", dsn)
    monkeypatch.setenv("REDIS_URL", redis_server.url)
    async with lifespan(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            yield c


async def test_enqueue_and_get(http):
    r = await http.post("/jobs", json={"type": "email", "payload": {"to": "a@b.c"}})
    assert r.status_code == 201
    job = (await http.get(f"/jobs/{r.json()['id']}")).json()
    assert (job["status"], job["payload"]) == ("queued", {"to": "a@b.c"})
    assert (await http.get("/jobs/999999")).status_code == 404


async def test_idempotency(http):
    body = {"type": "email", "idempotency_key": "k"}
    a, b = await http.post("/jobs", json=body), await http.post("/jobs", json=body)
    assert (a.status_code, b.status_code) == (201, 200)
    assert a.json()["id"] == b.json()["id"]


async def test_batch(http):
    jobs = [{"type": "t", "idempotency_key": str(i % 3)} for i in range(5)]
    r = await http.post("/jobs/batch", json={"jobs": jobs})
    assert (len(r.json()["ids"]), r.json()["skipped"]) == (3, 2)
    assert (await http.get("/queues")).json() == {"default": {"ready": 3}}


@pytest.mark.parametrize(
    "body",
    [
        {},
        {"type": "has space"},
        {"type": "t", "delay_s": -1},
        {"type": "t", "max_attempts": 0},
        {"type": "t", "payload": "x" * 300_000},
        {"type": "t", "payload": {"a": "\x00"}},
    ],
)
async def test_rejects_bad_input(http, body):
    assert (await http.post("/jobs", json=body)).status_code == 422


async def test_concurrent_enqueues_get_their_own_ids(http):
    """They share INSERTs, and one unstorable job must not fail the others."""
    bad = '{"type": "t", "payload": {"n": "\\ud800"}}'
    posts = [http.post("/jobs", json={"type": "t", "payload": {"n": i}}) for i in range(100)]
    bad_post = http.post("/jobs", content=bad, headers={"content-type": "application/json"})
    *good, rejected = await asyncio.gather(*posts, bad_post)
    assert rejected.status_code == 422
    for i, r in enumerate(good):
        job = (await http.get(f"/jobs/{r.json()['id']}")).json()
        assert job["payload"] == {"n": i}


async def test_dead_letter_and_replay(http):
    job_id = (await http.post("/jobs", json={"type": "t"})).json()["id"]
    pool = app.state.pool
    lease, _ = await store.claim(pool, "default", 1, "w", 30)
    await store.finish(pool, [Outcome(job_id, lease, "dead", error="broken")])
    dead = (await http.get("/queues/default/dead")).json()
    assert [(d["id"], d["last_error"]) for d in dead] == [(job_id, "broken")]
    r = await http.post("/queues/default/dead/replay", json={"ids": [job_id]})
    assert r.json() == {"replayed": 1}
    assert (await http.get("/queues")).json() == {"default": {"ready": 1}}


async def test_metrics(http):
    await http.post("/jobs", json={"type": "t", "queue": "m"})
    assert 'jobqueue_enqueued_total{queue="m"} 1.0' in (await http.get("/metrics")).text
