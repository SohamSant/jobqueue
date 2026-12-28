"""Starts one API process and N workers, then enqueues over HTTP at a fixed rate.

    python -m loadtest.loadtest --rate 50000 --seconds 60 --workers 8

Latency is measured from when a request was *due*, not when it was sent. If the
server stalls, the requests queued behind the stall count as slow too, instead
of quietly being sent late (the "coordinated omission" mistake).

Uses a throwaway schema in DATABASE_URL.
"""

import argparse
import asyncio
import os
import subprocess
import sys
import time
import uuid

import aiohttp
import asyncpg


def pct(xs: list[float], p: float) -> float:
    return xs[min(len(xs) - 1, int(p * len(xs)))]


async def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--rate", type=int, default=50000, help="jobs per minute")
    p.add_argument("--seconds", type=int, default=60)
    p.add_argument("--workers", type=int, default=8)
    p.add_argument("--concurrency", type=int, default=16, help="per worker")
    p.add_argument("--job-ms", type=int, default=10, help="simulated work per job")
    p.add_argument("--port", type=int, default=8099)
    a = p.parse_args()

    base = os.environ["DATABASE_URL"]
    schema = "load_" + uuid.uuid4().hex[:8]
    db = await asyncpg.connect(base)
    await db.execute(f"CREATE SCHEMA {schema}")
    dsn = f"{base}{'&' if '?' in base else '?'}search_path={schema}"
    env = {**os.environ, "DATABASE_URL": dsn}
    procs = [
        subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "jobqueue.api:app", "--port", str(a.port)]
            + ["--log-level", "warning", "--no-access-log"],
            env=env,
        )
    ]
    worker = [sys.executable, "-m", "jobqueue.worker", "--handlers", "examples.handlers:registry"]
    worker += ["--concurrency", str(a.concurrency)]
    url = f"http://127.0.0.1:{a.port}"
    try:
        async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=200)) as http:
            for _ in range(100):
                try:
                    async with http.get(f"{url}/healthz") as r:
                        if r.status == 200:
                            break
                except aiohttp.ClientError:
                    pass
                await asyncio.sleep(0.1)
            else:
                raise SystemExit("API did not start")
            for _ in range(a.workers):
                procs.append(subprocess.Popen(worker, env=env, stderr=subprocess.DEVNULL))
            await asyncio.sleep(2)

            latencies: list[float] = []
            errors = 0
            body = {"type": "sleep", "payload": {"ms": a.job_ms}}

            async def send(due: float, measured: bool) -> None:
                nonlocal errors
                try:
                    async with http.post(f"{url}/jobs", json=body) as r:
                        await r.read()
                        ok = r.status == 201
                except aiohttp.ClientError:
                    ok = False
                if not ok:
                    errors += 1
                elif measured:
                    latencies.append((time.perf_counter() - due) * 1000)

            per_s = a.rate / 60
            warmup = int(5 * per_s)
            total = warmup + int(a.seconds * per_s)
            tasks = set()
            start = time.perf_counter()
            for i in range(total):
                due = start + i / per_s
                if (wait := due - time.perf_counter()) > 0:
                    await asyncio.sleep(wait)
                t = asyncio.create_task(send(due, i >= warmup))
                tasks.add(t)
                t.add_done_callback(tasks.discard)
            await asyncio.gather(*tasks)
            backlog = await db.fetchval(
                f"SELECT count(*) FROM {schema}.jobs WHERE status <> 'done'"
            )
            for _ in range(600):
                if not await db.fetchval(
                    f"SELECT count(*) FROM {schema}.jobs WHERE status <> 'done'"
                ):
                    break
                await asyncio.sleep(0.2)
            row = await db.fetchrow(
                f"""
                WITH m AS (SELECT * FROM {schema}.jobs ORDER BY id OFFSET $1)
                SELECT count(*) FILTER (WHERE status = 'done') AS done,
                       extract(epoch FROM max(finished_at) - min(created_at))::float8 AS took,
                       percentile_cont(ARRAY[0.5, 0.99]) WITHIN GROUP (ORDER BY
                         extract(epoch FROM finished_at - created_at)::float8 * 1000) AS e2e
                FROM m""",
                warmup,
            )
    finally:
        for proc in procs:
            proc.terminate()
        for proc in procs:
            proc.wait()
        await db.execute(f"DROP SCHEMA {schema} CASCADE")
        await db.close()

    latencies.sort()
    print(
        f"offered {a.rate}/min, {a.workers} workers: completed {row['done'] / row['took'] * 60:.0f}"
        f"/min | enqueue p50={pct(latencies, 0.5):.1f} p99={pct(latencies, 0.99):.1f}"
        f" p99.9={pct(latencies, 0.999):.1f} ms | enqueue-to-done p50={row['e2e'][0]:.0f}"
        f" p99={row['e2e'][1]:.0f} ms | backlog at end {backlog} | errors {errors}"
    )


if __name__ == "__main__":
    asyncio.run(main())
