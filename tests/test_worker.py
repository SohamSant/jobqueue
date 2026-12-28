import asyncio
import contextlib
import time

import pytest
from conftest import wait_until

from jobqueue import PermanentError, Registry, store
from jobqueue.store import NewJob
from jobqueue.wake import Waker
from jobqueue.worker import Worker, retry_delay

pytestmark = pytest.mark.asyncio


@contextlib.asynccontextmanager
async def working(pool, url, registry, **kw):
    w = Worker(pool, url, registry, queue="q", **{"visibility_s": 1, "poll_s": 0.1, **kw})
    task = asyncio.create_task(w.run())
    try:
        yield w
    finally:
        w.stop()
        await asyncio.wait_for(task, 10)


async def add(pool, type="t", **kw):
    return (await store.enqueue(pool, NewJob("q", type, kw.pop("payload", {}), **kw)))[0]


def has_status(pool, job_id, status):
    async def check():
        return (await store.get(pool, job_id))["status"] == status

    return check


async def test_runs_sync_and_async_handlers(pool, redis_server):
    reg, seen = Registry(), []

    @reg.job("a")
    async def a(job):
        seen.append(job.payload["n"])

    @reg.job("s")
    def s(job):
        seen.append(job.payload["n"])

    ids = [await add(pool, "a", payload={"n": 1}), await add(pool, "s", payload={"n": 2})]
    async with working(pool, redis_server.url, reg):
        for i in ids:
            await wait_until(has_status(pool, i, "done"))
    assert sorted(seen) == [1, 2]


async def test_retries_with_growing_delays_then_succeeds(pool, redis_server):
    reg, times = Registry(), []

    @reg.job("t")
    async def t(job):
        times.append(time.monotonic())
        if job.attempt < 4:
            raise RuntimeError("not yet")

    job_id = await add(pool, backoff_s=0.2)
    async with working(pool, redis_server.url, reg, poll_s=0.02):
        await wait_until(has_status(pool, job_id, "done"))
    gaps = [b - a for a, b in zip(times, times[1:], strict=False)]
    assert len(gaps) == 3
    for gap, full in zip(gaps, (0.2, 0.4, 0.8), strict=True):
        assert full * 0.5 <= gap <= full + 0.3


async def test_dead_letter_paths(pool, redis_server):
    reg, runs = Registry(), {"fail": 0, "bad": 0}

    @reg.job("fail")
    async def fail(job):
        runs["fail"] += 1
        raise ValueError("boom\x00")

    @reg.job("bad")
    async def bad(job):
        runs["bad"] += 1
        raise PermanentError("never")

    f = await add(pool, "fail", max_attempts=3, backoff_s=0)
    b = await add(pool, "bad")
    u = await add(pool, "unregistered")
    async with working(pool, redis_server.url, reg):
        for i in (f, b, u):
            await wait_until(has_status(pool, i, "dead"))
    assert runs == {"fail": 3, "bad": 1}
    assert "ValueError: boom" in (await store.get(pool, f))["last_error"]


async def test_timeout_is_retried(pool, redis_server):
    reg = Registry()

    @reg.job("t")
    async def t(job):
        if job.attempt == 1:
            await asyncio.sleep(60)

    job_id = await add(pool, timeout_s=0.1, backoff_s=0)
    async with working(pool, redis_server.url, reg):
        await wait_until(has_status(pool, job_id, "done"))
    assert (await store.get(pool, job_id))["attempts"] == 2


async def test_heartbeat_keeps_a_long_job(pool, redis_server):
    reg, runs = Registry(), []

    @reg.job("t")
    async def t(job):
        runs.append(1)
        await asyncio.sleep(1.5)

    job_id = await add(pool)
    async with (
        working(pool, redis_server.url, reg, visibility_s=0.45),
        working(pool, redis_server.url, reg, visibility_s=0.45),
    ):
        await wait_until(has_status(pool, job_id, "done"))
    assert len(runs) == 1


async def test_job_is_cancelled_when_its_lease_is_lost(pool, redis_server):
    reg, cancelled = Registry(), asyncio.Event()

    @reg.job("t")
    async def t(job):
        try:
            await asyncio.sleep(60)
        except asyncio.CancelledError:
            cancelled.set()
            raise

    job_id = await add(pool)
    async with working(pool, redis_server.url, reg, visibility_s=0.6):
        await wait_until(has_status(pool, job_id, "running"))
        await pool.execute(
            "UPDATE jobs SET lease_id = gen_random_uuid(), locked_until = now() + interval '1 hour'"
        )
        await asyncio.wait_for(cancelled.wait(), 5)


async def test_shutdown_finishes_quick_jobs_and_returns_slow_ones(pool, redis_server):
    reg = Registry()

    @reg.job("t")
    async def t(job):
        await asyncio.sleep(job.payload["s"])

    quick, slow = await add(pool, payload={"s": 0.3}), await add(pool, payload={"s": 60})
    async with working(pool, redis_server.url, reg, grace_s=1):
        await wait_until(has_status(pool, slow, "running"))
    assert (await store.get(pool, quick))["status"] == "done"
    row = await store.get(pool, slow)
    assert (row["status"], row["attempts"]) == ("queued", 0)


async def test_wakes_long_before_the_poll_interval(pool, redis_server):
    reg = Registry()
    reg.job("t")(lambda job: None)
    waker = Waker(redis_server.url)
    async with working(pool, redis_server.url, reg, poll_s=30):
        await asyncio.sleep(0.3)
        start = time.monotonic()
        job_id = await add(pool)
        waker.poke("q")
        await wait_until(has_status(pool, job_id, "done"), 5)
        assert time.monotonic() - start < 1
    await waker.close()


async def test_works_without_redis(pool, redis_server):
    reg = Registry()
    reg.job("t")(lambda job: None)
    redis_server.kill()
    async with working(pool, redis_server.url, reg):
        job_id = await add(pool)
        await wait_until(has_status(pool, job_id, "done"))


async def test_crashes_if_a_background_task_dies(pool, redis_server, monkeypatch):
    """Otherwise the heartbeat would keep finished jobs locked forever."""
    reg = Registry()
    reg.job("t")(lambda job: None)

    async def broken(*_):
        raise ZeroDivisionError("a bug")

    monkeypatch.setattr(store, "finish", broken)
    await add(pool)
    w = Worker(pool, redis_server.url, reg, queue="q", poll_s=0.1)
    with pytest.raises(ZeroDivisionError):
        await asyncio.wait_for(w.run(), 5)


async def test_backoff_is_capped():
    assert 1 <= retry_delay(1, 2) <= 2
    assert 8 <= retry_delay(4, 2) <= 16
    assert retry_delay(100, 2) <= store.MAX_BACKOFF_S
