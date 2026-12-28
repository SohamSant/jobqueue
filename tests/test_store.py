import asyncio

import pytest

from jobqueue import store
from jobqueue.store import NewJob, Outcome

pytestmark = pytest.mark.asyncio


def new(**kw):
    return NewJob(**{"queue": "q", "type": "t", "payload": {}, **kw})


async def claim(pool, n=10, visibility_s=30.0):
    lease, rows = await store.claim(pool, "q", n, "w", visibility_s)
    return lease, sorted(r["id"] for r in rows)


async def test_concurrent_claims_never_overlap(pool):
    ids = await store.enqueue_many(pool, [new() for _ in range(500)])
    claims = await asyncio.gather(*(claim(pool, 20) for _ in range(40)))
    got = [i for _, rows in claims for i in rows]
    assert len(got) == len(set(got))
    while True:  # Racing claims may skip rows; whatever is left is still there.
        _, more = await claim(pool, 100)
        if not more:
            break
        got += more
    assert sorted(got) == sorted(ids)


async def test_order_is_priority_then_age(pool):
    low, _ = await store.enqueue(pool, new(priority=-1))
    first, _ = await store.enqueue(pool, new())
    second, _ = await store.enqueue(pool, new())
    high, _ = await store.enqueue(pool, new(priority=5))
    order = [(await claim(pool, 1))[1][0] for _ in range(4)]
    assert order == [high, first, second, low]


async def test_delayed_job_waits(pool):
    await store.enqueue(pool, new(delay_s=0.3))
    assert (await claim(pool))[1] == []
    await asyncio.sleep(0.35)
    assert len((await claim(pool))[1]) == 1


async def test_idempotency_key_creates_one_job_under_a_race(pool):
    results = await asyncio.gather(
        *(store.enqueue(pool, new(idempotency_key="order-1")) for _ in range(20))
    )
    assert len({i for i, _ in results}) == 1
    assert sum(created for _, created in results) == 1
    _, created = await store.enqueue(pool, new(queue="other", idempotency_key="order-1"))
    assert created


async def test_worker_that_lost_its_lease_cannot_finish_or_extend(pool):
    job_id, _ = await store.enqueue(pool, new(backoff_s=0))
    old, _ = await claim(pool, visibility_s=0.05)
    await asyncio.sleep(0.1)
    assert [r["status"] for r in await store.reap(pool)] == ["queued"]
    current, ids = await claim(pool)
    assert ids == [job_id]
    assert await store.extend(pool, [(job_id, old)], 30) == set()
    assert await store.finish(pool, [Outcome(job_id, old, "dead")]) == set()
    assert await store.finish(pool, [Outcome(job_id, current, "done")]) == {job_id}
    assert (await store.get(pool, job_id))["status"] == "done"


async def test_job_that_keeps_killing_workers_is_dead_lettered(pool):
    job_id, _ = await store.enqueue(pool, new(max_attempts=3, backoff_s=0))
    statuses = []
    for _ in range(3):
        assert (await claim(pool, visibility_s=0.01))[1] == [job_id]
        await asyncio.sleep(0.03)
        statuses += [r["status"] for r in await store.reap(pool)]
    assert statuses == ["queued", "queued", "dead"]
    assert "visibility timeout" in (await store.get(pool, job_id))["last_error"]


async def test_extend_keeps_the_job_from_the_reaper(pool):
    job_id, _ = await store.enqueue(pool, new())
    lease, _ = await claim(pool, visibility_s=0.05)
    assert await store.extend(pool, [(job_id, lease)], 30) == {job_id}
    await asyncio.sleep(0.1)
    assert await store.reap(pool) == []


async def test_release_does_not_use_an_attempt(pool):
    job_id, _ = await store.enqueue(pool, new(max_attempts=1))
    lease, _ = await claim(pool)
    await store.release(pool, [(job_id, lease)])
    row = await store.get(pool, job_id)
    assert (row["status"], row["attempts"]) == ("queued", 0)


async def test_replay_and_purge(pool):
    a, _ = await store.enqueue(pool, new())
    b, _ = await store.enqueue(pool, new())
    lease, _ = await claim(pool)
    await store.finish(pool, [Outcome(a, lease, "dead", error="x"), Outcome(b, lease, "done")])
    assert [r["id"] for r in await store.list_dead(pool, "q", 0, 10)] == [a]
    assert await store.replay_dead(pool, "q", [b]) == 0  # Not dead.
    assert await store.replay_dead(pool, "q", None) == 1
    assert (await store.get(pool, a))["attempts"] == 0
    assert await store.purge_done(pool, 3600) == 0
    assert await store.purge_done(pool, 0) == 1
    assert await store.get(pool, b) is None


async def test_claim_uses_the_ready_index(pool):
    await store.enqueue_many(pool, [new() for _ in range(1000)])
    await pool.execute("UPDATE jobs SET status = 'done' WHERE id % 100 <> 0")
    await pool.execute("ANALYZE jobs")
    plan = await pool.fetch(
        """EXPLAIN SELECT id FROM jobs WHERE queue = 'q' AND status = 'queued'
           AND run_at <= now() ORDER BY priority DESC, run_at, id LIMIT 10"""
    )
    assert "jobs_ready" in "\n".join(r[0] for r in plan)
