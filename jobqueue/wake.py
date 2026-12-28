"""Redis wake-ups: tell idle workers there is work, so they need not poll hard.

Redis carries no job data. A lost wake-up, or Redis being down, only means a
worker notices the job at its next poll instead of immediately.
"""

import asyncio
import contextlib
import logging

import redis.asyncio as redis
from redis.exceptions import RedisError

log = logging.getLogger(__name__)
MAX_TOKENS = 256  # Unused wake-ups per queue. More than this adds nothing.
ERRORS = (RedisError, OSError, asyncio.TimeoutError)


def _key(queue: str) -> str:
    return f"jobqueue:wake:{queue}"


class Waker:
    """poke() returns at once and never fails; a background task does the I/O."""

    def __init__(self, url: str) -> None:
        self._redis = redis.from_url(url, socket_timeout=1, socket_connect_timeout=1)
        self._pending: dict[str, int] = {}
        self._event = asyncio.Event()
        self._task = asyncio.create_task(self._run())

    def poke(self, queue: str, n: int = 1) -> None:
        self._pending[queue] = min(MAX_TOKENS, self._pending.get(queue, 0) + n)
        self._event.set()

    async def _run(self) -> None:
        while True:
            await self._event.wait()
            self._event.clear()
            pending, self._pending = self._pending, {}
            try:
                async with self._redis.pipeline(transaction=False) as pipe:
                    for queue, n in pending.items():
                        pipe.rpush(_key(queue), *([1] * n))
                        pipe.ltrim(_key(queue), 0, MAX_TOKENS - 1)
                    await pipe.execute()
            except ERRORS as e:
                log.warning("redis unavailable, workers fall back to polling: %s", e)
                await asyncio.sleep(1)

    async def close(self) -> None:
        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._task
        await self._redis.aclose()


class Sleeper:
    """The worker's side: sleep until woken, or until `timeout_s` passes."""

    def __init__(self, url: str) -> None:
        self._redis = redis.from_url(url, socket_timeout=None, socket_connect_timeout=1)

    async def sleep(self, queue: str, timeout_s: float) -> None:
        try:
            # The outer timeout covers a Redis that accepts and then hangs.
            await asyncio.wait_for(
                self._redis.blpop([_key(queue)], timeout=timeout_s), timeout_s + 1
            )
        except ERRORS:
            await asyncio.sleep(timeout_s)

    async def close(self) -> None:
        await self._redis.aclose()
