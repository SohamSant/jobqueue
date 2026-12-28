"""Worker process.  python -m jobqueue.worker --handlers examples.handlers:registry

Run as many as you like, on any machine that can reach PostgreSQL. They never
talk to each other: row locks decide who gets which job.
"""

import argparse
import asyncio
import contextlib
import importlib
import inspect
import logging
import os
import random
import signal
import socket
import time
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import asyncpg
from prometheus_client import start_http_server

from . import metrics, store
from .registry import Job, PermanentError, Registry
from .store import DB_ERRORS
from .wake import Sleeper, Waker

log = logging.getLogger("jobqueue.worker")


def retry_delay(attempt: int, base_s: float) -> float:
    """Exponential backoff. The jitter stops jobs that failed together, such as
    during an outage downstream, from all coming back at the same moment."""
    return min(store.MAX_BACKOFF_S, base_s * 2 ** (attempt - 1)) * random.uniform(0.5, 1)


@dataclass
class Running:
    lease_id: uuid.UUID
    task: asyncio.Task | None = None
    lost: bool = False


class Worker:
    def __init__(
        self,
        pool: asyncpg.Pool,
        redis_url: str,
        registry: Registry,
        *,
        queue: str = "default",
        concurrency: int = 32,
        visibility_s: float = 30.0,
        poll_s: float = 1.0,
        grace_s: float = 20.0,
        retention_s: float = 7 * 86400,
    ) -> None:
        self.pool = pool
        self.registry = registry
        self.queue = queue
        self.concurrency = concurrency
        self.visibility_s = visibility_s
        self.poll_s = poll_s
        self.grace_s = grace_s
        self.retention_s = retention_s
        self.name = f"{socket.gethostname()}:{os.getpid()}"
        self._redis_url = redis_url
        self._running: dict[int, Running] = {}
        self._stop = asyncio.Event()
        self._slot_free = asyncio.Event()
        self._finished: list[tuple[store.Outcome, str, str]] = []
        self._finished_event = asyncio.Event()
        # Heartbeats and results update the same rows; one at a time, or the
        # two statements could deadlock with each other.
        self._row_lock = asyncio.Lock()
        self._threads = ThreadPoolExecutor(concurrency, "handler")

    def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        self._sleeper = Sleeper(self._redis_url)
        self._waker = Waker(self._redis_url)
        background = [
            asyncio.create_task(c)
            for c in (self._heartbeat_loop(), self._report_loop(), self._reap_loop())
        ]
        main = asyncio.create_task(self._claim_and_drain())
        try:
            await asyncio.wait({main, *background}, return_when=asyncio.FIRST_COMPLETED)
            # If a background task died, crash. Limping on would be worse: a
            # heartbeat without the reporter keeps finished jobs locked forever.
            for t in (*background, main):
                if t.done():
                    t.result()
        finally:
            main.cancel()
            await asyncio.gather(main, return_exceptions=True)
            for t in background:
                t.cancel()
            await asyncio.gather(*background, return_exceptions=True)
            await self._sleeper.close()
            await self._waker.close()
            self._threads.shutdown(wait=False, cancel_futures=True)

    async def _claim_and_drain(self) -> None:
        await self._claim_loop()
        await self._drain()

    # ------------------------------------------------------------- claiming

    async def _claim_loop(self) -> None:
        stopped = asyncio.create_task(self._stop.wait())
        try:
            while not self._stop.is_set():
                free = self.concurrency - len(self._running)
                if free == 0:
                    self._slot_free.clear()
                    await self._first(self._slot_free.wait(), stopped)
                    await asyncio.sleep(0.002)  # Let a few more finish: bigger claims.
                    continue
                try:
                    lease_id, rows = await store.claim(
                        self.pool, self.queue, free, self.name, self.visibility_s
                    )
                except DB_ERRORS as e:
                    log.warning("claim failed: %r", e)
                    await self._first(asyncio.sleep(self.poll_s), stopped)
                    continue
                for row in rows:
                    self._start(lease_id, row)
                if not rows:
                    await self._first(self._sleeper.sleep(self.queue, self.poll_s), stopped)
        finally:
            stopped.cancel()

    @staticmethod
    async def _first(coro, stopped: asyncio.Task) -> None:
        task = asyncio.ensure_future(coro)
        await asyncio.wait({task, stopped}, return_when=asyncio.FIRST_COMPLETED)
        if not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    def _start(self, lease_id: uuid.UUID, row: asyncpg.Record) -> None:
        running = self._running[row["id"]] = Running(lease_id)
        metrics.RUNNING.labels(self.queue).set(len(self._running))
        metrics.WAIT_SECONDS.labels(self.queue).observe(max(0, row["waited_s"]))
        running.task = asyncio.create_task(self._execute(running, row))

    # -------------------------------------------------------------- running

    async def _execute(self, running: Running, row: asyncpg.Record) -> None:
        job = Job(
            id=row["id"],
            type=row["type"],
            payload=row["payload"],
            attempt=row["attempts"],
            max_attempts=row["max_attempts"],
            timeout_s=row["timeout_s"],
        )
        start = time.perf_counter()
        status, delay, error = "done", 0.0, None
        try:
            handler = self.registry.handlers.get(job.type)
            if handler is None:
                raise PermanentError(f"no handler registered for {job.type!r}")
            async with asyncio.timeout(job.timeout_s):
                if inspect.iscoroutinefunction(handler):
                    await handler(job)
                else:
                    loop = asyncio.get_running_loop()
                    await loop.run_in_executor(self._threads, handler, job)
        except asyncio.CancelledError:
            if running.lost:  # Another worker has the job now.
                self._forget(job.id)
                metrics.PROCESSED.labels(self.queue, job.type, "lost_lease").inc()
                return
            raise
        except PermanentError as e:
            status, error = "dead", f"PermanentError: {e}"
        except Exception as e:
            if isinstance(e, TimeoutError):
                error = f"TimeoutError: {e or f'exceeded {job.timeout_s:g}s'}"
            else:
                error = "".join(traceback.format_exception(e))[-4000:]
            if job.attempt >= job.max_attempts:
                status = "dead"
            else:
                status, delay = "queued", retry_delay(job.attempt, row["backoff_s"])
        metrics.RUN_SECONDS.labels(self.queue, job.type).observe(time.perf_counter() - start)
        if error:
            # PostgreSQL text cannot hold NUL.
            error = error.replace("\x00", "")
            log.warning(
                "job %d attempt %d -> %s: %s",
                job.id,
                job.attempt,
                status,
                error.strip().splitlines()[-1],
            )
        outcome = store.Outcome(job.id, running.lease_id, status, delay, error)
        label = {"queued": "retry"}.get(status, status)
        self._finished.append((outcome, job.type, label))
        self._finished_event.set()

    def _forget(self, job_id: int) -> None:
        self._running.pop(job_id, None)
        metrics.RUNNING.labels(self.queue).set(len(self._running))
        self._slot_free.set()

    # ----------------------------------------------------------- background

    async def _report_loop(self) -> None:
        """Results that arrive during one UPDATE are written by the next. A job
        keeps its slot and its heartbeat until its result is stored."""
        while True:
            await self._finished_event.wait()
            self._finished_event.clear()
            batch, self._finished = self._finished, []
            while batch:
                try:
                    async with self._row_lock:
                        saved = await store.finish(self.pool, [o for o, _, _ in batch])
                except DB_ERRORS as e:
                    log.warning("cannot store %d results, retrying: %r", len(batch), e)
                    await asyncio.sleep(0.5)
                    continue
                for outcome, job_type, label in batch:
                    if outcome.id not in saved:
                        label = "lost_lease"
                    metrics.PROCESSED.labels(self.queue, job_type, label).inc()
                    self._forget(outcome.id)
                batch = []

    async def _heartbeat_loop(self) -> None:
        """Three heartbeats per visibility timeout, so one can fail safely."""
        while True:
            await asyncio.sleep(self.visibility_s / 3)
            try:
                async with self._row_lock:
                    leases = [(i, r.lease_id) for i, r in self._running.items()]
                    if not leases:
                        continue
                    held = await store.extend(self.pool, leases, self.visibility_s)
            except DB_ERRORS as e:
                log.warning("heartbeat failed: %r", e)
                continue
            for job_id, lease_id in leases:
                r = self._running.get(job_id)
                if job_id in held or r is None or r.lease_id != lease_id:
                    continue
                if r.task is not None and not r.task.done():
                    log.warning("job %d: lease lost, stopping it", job_id)
                    r.lost = True
                    r.task.cancel()

    async def _reap_loop(self) -> None:
        """Every worker does this, so there is no scheduler to keep alive."""
        next_purge = 0.0
        while True:
            await asyncio.sleep(random.uniform(0.5, 1.5) * min(1.0, self.visibility_s / 2))
            try:
                for r in await store.reap(self.pool):
                    metrics.REAPED.labels(r["queue"], r["status"]).inc()
                    log.warning("job %d: visibility timeout expired -> %s", r["id"], r["status"])
                if time.monotonic() >= next_purge:
                    n = await store.purge_done(self.pool, self.retention_s)
                    next_purge = time.monotonic() + (1 if n else 60)
            except DB_ERRORS as e:
                log.warning("maintenance failed: %r", e)

    # ------------------------------------------------------------- shutdown

    async def _drain(self) -> None:
        """Give running jobs grace_s to finish, then hand the rest back."""
        deadline = time.monotonic() + self.grace_s
        while self._running and time.monotonic() < deadline:
            await asyncio.sleep(0.02)
        if not self._running:
            return
        leases = [(i, r.lease_id) for i, r in self._running.items()]
        log.warning("returning %d unfinished jobs to the queue", len(leases))
        tasks = [r.task for r in self._running.values() if r.task]
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            async with self._row_lock:
                await store.release(self.pool, leases)
        except DB_ERRORS as e:
            log.warning("release failed, leases will expire instead: %r", e)
        self._waker.poke(self.queue, len(leases))
        await asyncio.sleep(0.05)


def load_registry(spec: str) -> Registry:
    module, _, attr = spec.partition(":")
    obj = getattr(importlib.import_module(module), attr or "registry")
    if not isinstance(obj, Registry):
        raise TypeError(f"{spec} is not a Registry")
    return obj


async def amain(args: argparse.Namespace) -> None:
    registry = load_registry(args.handlers)
    while True:
        try:
            pool = await store.connect(args.database_url, max_size=4)
            break
        except DB_ERRORS as e:
            log.warning("waiting for the database: %r", e)
            await asyncio.sleep(1)
    worker = Worker(
        pool,
        args.redis_url,
        registry,
        queue=args.queue,
        concurrency=args.concurrency,
        visibility_s=args.visibility,
        poll_s=args.poll,
        grace_s=args.grace,
    )
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, worker.stop)
    if args.metrics_port:
        start_http_server(args.metrics_port)
    log.info("worker %s on queue %r, concurrency %d", worker.name, args.queue, args.concurrency)
    await worker.run()
    await pool.close()


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--handlers", required=True, metavar="MODULE:REGISTRY")
    p.add_argument("--queue", default="default")
    p.add_argument("--concurrency", type=int, default=32)
    p.add_argument("--visibility", type=float, default=30, help="visibility timeout, seconds")
    p.add_argument("--poll", type=float, default=1, help="poll interval when idle, seconds")
    p.add_argument("--grace", type=float, default=20, help="seconds to finish jobs on SIGTERM")
    p.add_argument("--metrics-port", type=int, default=0)
    p.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    p.add_argument("--redis-url", default=os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    args = p.parse_args()
    if not args.database_url:
        p.error("set DATABASE_URL or pass --database-url")
    if args.concurrency < 1 or args.visibility <= 0 or args.poll <= 0:
        p.error("--concurrency, --visibility and --poll must be positive")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        import uvloop

        uvloop.run(amain(args))
    except ImportError:
        asyncio.run(amain(args))


if __name__ == "__main__":
    main()
