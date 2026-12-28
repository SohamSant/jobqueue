"""Real worker processes, killed with SIGKILL while jobs flow, plus a Redis
outage and dropped database connections. No job may be lost.

    CHAOS_JOBS=20000 pytest tests/test_chaos.py -s
"""

import asyncio
import os
import random
import subprocess
import sys
from pathlib import Path

import pytest
from conftest import wait_until

from jobqueue import Registry, store
from jobqueue.store import NewJob

pytestmark = pytest.mark.asyncio
registry = Registry()
_pool = None


@registry.job("record")
async def record(job):
    """Logs every execution, so the test can see what really ran."""
    global _pool
    if _pool is None:
        import asyncpg

        _pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=4)
    await asyncio.sleep(random.uniform(0, 0.03))
    if random.random() < 0.1:
        raise RuntimeError("random failure")
    await _pool.execute("INSERT INTO executions VALUES ($1)", job.id)


async def test_no_job_is_lost(dsn, pool, redis_server):
    total = int(os.environ.get("CHAOS_JOBS", 4000))
    await pool.execute("CREATE TABLE executions (job_id bigint)")
    root = Path(__file__).parent.parent
    env = {
        **os.environ,
        "DATABASE_URL": dsn,
        "REDIS_URL": redis_server.url,
        "PYTHONPATH": f"{root}:{root / 'tests'}",
    }

    def spawn():
        cmd = [sys.executable, "-m", "jobqueue.worker", "--handlers", "test_chaos:registry"]
        cmd += ["--queue", "q", "--visibility", "2", "--concurrency", "16", "--poll", "0.2"]
        return subprocess.Popen(cmd, env=env, stderr=subprocess.DEVNULL)

    workers = [spawn() for _ in range(4)]
    ids: list[int] = []

    async def produce():
        while len(ids) < total:
            batch = [NewJob("q", "record", {}, max_attempts=50, backoff_s=0.05) for _ in range(50)]
            try:
                ids.extend(await store.enqueue_many(pool, batch))
            except Exception:  # Connection dropped: not stored, or stored and unseen.
                pass
            await asyncio.sleep(0.02)

    async def left():
        return await pool.fetchval("SELECT count(*) FROM jobs WHERE status IN ('queued','running')")

    kills = 0
    try:
        producer = asyncio.create_task(produce())
        while not producer.done() or await left() > total * 0.05:
            await asyncio.sleep(random.uniform(0.3, 0.8))
            victim = random.randrange(len(workers))
            workers[victim].kill()
            workers[victim].wait()
            workers[victim] = spawn()
            kills += 1
            if kills == 3:
                redis_server.kill()
            if kills == 6:
                redis_server.start()
            if kills % 3 == 0:
                try:
                    await pool.execute(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> "
                        "pg_backend_pid() AND datname = current_database() AND query LIKE '%jobs%'"
                    )
                except Exception:
                    pass
            assert kills < 500, "no progress"
        await producer

        async def finished():
            return await left() == 0

        await wait_until(finished, 60)
    finally:
        for w in workers:
            w.kill()
            w.wait()

    runs = dict(await pool.fetch("SELECT job_id, count(*) FROM executions GROUP BY 1"))
    lost = [i for i in ids if i not in runs]
    extra = sum(n - 1 for n in runs.values())
    print(f"\n{len(ids)} jobs, {kills} workers killed: {len(lost)} lost, {extra} ran twice")
    assert lost == []
    assert await pool.fetchval("SELECT count(*) FROM jobs WHERE status <> 'done'") == 0
