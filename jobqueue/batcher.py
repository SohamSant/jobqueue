"""Group commit for single enqueues.

Requests that arrive while an INSERT is running share the next one. Under load
that turns hundreds of transactions a second into a few large ones; when idle, a
request is written immediately. A caller only gets its id after the commit.
"""

import asyncio
import contextlib

import asyncpg

from . import store

MAX_BATCH = 200


class Batcher:
    def __init__(self, pool: asyncpg.Pool, writers: int = 2) -> None:
        self._pool = pool
        self._queue: asyncio.Queue[tuple[store.NewJob, asyncio.Future]] = asyncio.Queue()
        self._tasks = [asyncio.create_task(self._run()) for _ in range(writers)]

    async def enqueue(self, job: store.NewJob) -> int:
        """For jobs without an idempotency key."""
        future = asyncio.get_running_loop().create_future()
        self._queue.put_nowait((job, future))
        return await future

    async def _run(self) -> None:
        while True:
            batch = [await self._queue.get()]
            while len(batch) < MAX_BATCH and not self._queue.empty():
                batch.append(self._queue.get_nowait())
            await self._write(batch)

    async def _write(self, batch: list[tuple[store.NewJob, asyncio.Future]]) -> None:
        try:
            ids = await store.enqueue_many(self._pool, [job for job, _ in batch])
        except asyncpg.DataError as e:
            if len(batch) == 1:
                self._fail(batch, e)
                return
            for item in batch:  # One bad job must not fail its neighbours.
                await self._write([item])
        except Exception as e:
            self._fail(batch, e)
        else:
            # With no conflicts possible, ids come back in insertion order.
            for (_, future), job_id in zip(batch, ids, strict=True):
                if not future.done():
                    future.set_result(job_id)

    @staticmethod
    def _fail(batch: list[tuple[store.NewJob, asyncio.Future]], e: Exception) -> None:
        for _, future in batch:
            if not future.done():
                future.set_exception(e)

    async def close(self) -> None:
        for t in self._tasks:
            t.cancel()
        for t in self._tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await t
