"""Sample jobs, also used by the load test."""

import asyncio
import random

from jobqueue import Job, PermanentError, Registry

registry = Registry()


@registry.job("noop")
async def noop(job: Job) -> None:
    pass


@registry.job("sleep")
async def sleep(job: Job) -> None:
    """Stands in for a call to another service."""
    await asyncio.sleep(job.payload.get("ms", 10) / 1000)


@registry.job("flaky")
async def flaky(job: Job) -> None:
    if random.random() < job.payload.get("p", 0.5):
        raise RuntimeError("the downstream service returned 503")


@registry.job("invalid")
def invalid(job: Job) -> None:
    raise PermanentError("this payload can never succeed")
