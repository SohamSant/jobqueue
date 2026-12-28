"""Needs a real PostgreSQL (DATABASE_URL). Every test gets its own schema.
Redis servers are started by the tests that need one."""

import asyncio
import os
import shutil
import socket
import subprocess
import time
import uuid

import asyncpg
import pytest
import pytest_asyncio

from jobqueue import store

BASE_DSN = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/postgres")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class RedisServer:
    def __init__(self) -> None:
        self.port = free_port()
        self.url = f"redis://127.0.0.1:{self.port}/0"
        self.proc = None

    def start(self) -> None:
        exe = shutil.which("redis-server")
        if not exe:
            pytest.skip("redis-server is not installed")
        self.proc = subprocess.Popen(
            [exe, "--port", str(self.port), "--save", "", "--appendonly", "no"],
            stdout=subprocess.DEVNULL,
        )
        for _ in range(100):
            with socket.socket() as s:
                if s.connect_ex(("127.0.0.1", self.port)) == 0:
                    return
            time.sleep(0.02)
        raise RuntimeError("redis did not start")

    def kill(self) -> None:
        if self.proc:
            self.proc.kill()
            self.proc.wait()
            self.proc = None


@pytest.fixture
def redis_server():
    r = RedisServer()
    r.start()
    yield r
    r.kill()


@pytest_asyncio.fixture
async def dsn():
    schema = "t_" + uuid.uuid4().hex[:12]
    admin = await asyncpg.connect(BASE_DSN)
    await admin.execute(f"CREATE SCHEMA {schema}")
    sep = "&" if "?" in BASE_DSN else "?"
    yield f"{BASE_DSN}{sep}search_path={schema}"
    await admin.execute(f"DROP SCHEMA {schema} CASCADE")
    await admin.close()


@pytest_asyncio.fixture
async def pool(dsn):
    p = await store.connect(dsn, max_size=20)
    yield p
    await p.close()


async def wait_until(check, timeout=15.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if await check():
            return
        await asyncio.sleep(0.02)
    raise AssertionError("condition not met in time")
