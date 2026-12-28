"""Every SQL statement. PostgreSQL is the only source of truth."""

import json
import uuid
from dataclasses import dataclass
from importlib.resources import files

import asyncpg

MAX_BACKOFF_S = 3600.0

# "The database is unwell, try again shortly." InternalClientError belongs here:
# asyncpg raises it when a connection dies while being returned to the pool.
DB_ERRORS = (
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,
    OSError,
    TimeoutError,
)


async def connect(dsn: str, *, min_size: int = 1, max_size: int = 10) -> asyncpg.Pool:
    async def init(conn: asyncpg.Connection) -> None:
        await conn.set_type_codec(
            "jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog"
        )

    pool = await asyncpg.create_pool(
        dsn, min_size=min_size, max_size=max_size, init=init, command_timeout=30
    )
    async with pool.acquire() as conn, conn.transaction():
        # Many processes start together; let one at a time create the schema.
        await conn.execute("SELECT pg_advisory_xact_lock(727001)")
        if await conn.fetchval("SELECT to_regclass('jobs_idempotency')") is None:
            await conn.execute(files("jobqueue").joinpath("schema.sql").read_text())
    return pool


@dataclass(frozen=True)
class NewJob:
    queue: str
    type: str
    payload: object
    priority: int = 0
    delay_s: float = 0.0
    max_attempts: int = 5
    backoff_s: float = 2.0
    timeout_s: float = 300.0
    idempotency_key: str | None = None


@dataclass(frozen=True)
class Outcome:
    """What a worker reports about one attempt."""

    id: int
    lease_id: uuid.UUID
    status: str  # done | dead | queued (to retry)
    delay_s: float = 0.0
    error: str | None = None


_INSERT = """
INSERT INTO jobs (queue, type, payload, priority, run_at, max_attempts, backoff_s,
                  timeout_s, idempotency_key)
SELECT q, t, p, pr, now() + make_interval(secs => d), ma, b, ti, k
FROM unnest($1::text[], $2::text[], $3::jsonb[], $4::smallint[], $5::float8[],
            $6::int[], $7::real[], $8::real[], $9::text[])
     WITH ORDINALITY AS u(q, t, p, pr, d, ma, b, ti, k, ord)
ORDER BY ord
ON CONFLICT (queue, idempotency_key) WHERE idempotency_key IS NOT NULL DO NOTHING
RETURNING id
"""


async def enqueue(pool: asyncpg.Pool, job: NewJob) -> tuple[int, bool]:
    """Returns (id, created). With an idempotency key that is already in use,
    returns the existing job and created=False."""
    while True:
        ids = await enqueue_many(pool, [job])
        if ids:
            return ids[0], True
        existing = await pool.fetchval(
            "SELECT id FROM jobs WHERE queue = $1 AND idempotency_key = $2",
            job.queue,
            job.idempotency_key,
        )
        if existing is not None:
            return existing, False
        # It was purged between the two statements: insert again.


async def enqueue_many(pool: asyncpg.Pool, jobs: list[NewJob]) -> list[int]:
    """All or nothing. Jobs whose idempotency key is taken are left out."""
    rows = await pool.fetch(
        _INSERT,
        [j.queue for j in jobs],
        [j.type for j in jobs],
        [j.payload for j in jobs],
        [j.priority for j in jobs],
        [j.delay_s for j in jobs],
        [j.max_attempts for j in jobs],
        [j.backoff_s for j in jobs],
        [j.timeout_s for j in jobs],
        [j.idempotency_key for j in jobs],
    )
    return [r["id"] for r in rows]


# SKIP LOCKED lets workers claim side by side without waiting for each other.
# MATERIALIZED makes the LIMIT apply exactly once.
_CLAIM = """
WITH next AS MATERIALIZED (
    SELECT id FROM jobs
    WHERE queue = $1 AND status = 'queued' AND run_at <= now()
    ORDER BY priority DESC, run_at, id
    LIMIT $2
    FOR UPDATE SKIP LOCKED
)
UPDATE jobs j
SET status = 'running', attempts = attempts + 1, lease_id = $3, worker = $4,
    locked_until = now() + make_interval(secs => $5)
FROM next WHERE j.id = next.id
RETURNING j.id, j.type, j.payload, j.attempts, j.max_attempts, j.backoff_s, j.timeout_s,
          extract(epoch FROM now() - j.run_at)::float8 AS waited_s
"""


async def claim(
    pool: asyncpg.Pool, queue: str, limit: int, worker: str, visibility_s: float
) -> tuple[uuid.UUID, list[asyncpg.Record]]:
    lease_id = uuid.uuid4()
    return lease_id, await pool.fetch(_CLAIM, queue, limit, lease_id, worker, visibility_s)


async def extend(
    pool: asyncpg.Pool, leases: list[tuple[int, uuid.UUID]], visibility_s: float
) -> set[int]:
    """Heartbeat. Returns the ids still held; the rest belong to someone else."""
    rows = await pool.fetch(
        """
        UPDATE jobs j SET locked_until = now() + make_interval(secs => $3)
        FROM unnest($1::bigint[], $2::uuid[]) AS u(id, lease)
        WHERE j.id = u.id AND j.lease_id = u.lease AND j.status = 'running'
        RETURNING j.id
        """,
        [i for i, _ in leases],
        [lease for _, lease in leases],
        visibility_s,
    )
    return {r["id"] for r in rows}


async def finish(pool: asyncpg.Pool, outcomes: list[Outcome]) -> set[int]:
    """Record results. The lease check stops a worker that lost a job from
    overwriting the result of the worker that has it now."""
    rows = await pool.fetch(
        """
        UPDATE jobs j
        SET status = u.status, last_error = coalesce(u.error, j.last_error),
            run_at = CASE WHEN u.status = 'queued'
                          THEN now() + make_interval(secs => u.delay) ELSE j.run_at END,
            finished_at = CASE WHEN u.status = 'queued' THEN NULL ELSE now() END,
            lease_id = NULL, locked_until = NULL
        FROM unnest($1::bigint[], $2::uuid[], $3::text[], $4::float8[], $5::text[])
             AS u(id, lease, status, delay, error)
        WHERE j.id = u.id AND j.lease_id = u.lease AND j.status = 'running'
        RETURNING j.id
        """,
        [o.id for o in outcomes],
        [o.lease_id for o in outcomes],
        [o.status for o in outcomes],
        [o.delay_s for o in outcomes],
        [o.error for o in outcomes],
    )
    return {r["id"] for r in rows}


async def release(pool: asyncpg.Pool, leases: list[tuple[int, uuid.UUID]]) -> None:
    """Give unfinished jobs back on shutdown, without using up an attempt."""
    await pool.execute(
        """
        UPDATE jobs j SET status = 'queued', attempts = attempts - 1, run_at = now(),
                          lease_id = NULL, locked_until = NULL
        FROM unnest($1::bigint[], $2::uuid[]) AS u(id, lease)
        WHERE j.id = u.id AND j.lease_id = u.lease AND j.status = 'running'
        """,
        [i for i, _ in leases],
        [lease for _, lease in leases],
    )


async def reap(pool: asyncpg.Pool, limit: int = 500) -> list[asyncpg.Record]:
    """Recover jobs whose visibility timeout passed, normally because their
    worker died. The lost attempt counts, so a job that keeps killing its
    worker ends up in the dead-letter queue instead of looping forever."""
    return await pool.fetch(
        """
        WITH expired AS MATERIALIZED (
            SELECT id FROM jobs WHERE status = 'running' AND locked_until < now()
            ORDER BY locked_until LIMIT $1 FOR UPDATE SKIP LOCKED
        )
        UPDATE jobs j
        SET status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
            finished_at = CASE WHEN attempts >= max_attempts THEN now() END,
            run_at = CASE WHEN attempts >= max_attempts THEN run_at ELSE
                now() + make_interval(secs => (0.5 + random() / 2)
                    * least($2::float8, backoff_s * power(2, attempts - 1))) END,
            last_error = 'visibility timeout expired on worker ' || coalesce(worker, '?'),
            lease_id = NULL, locked_until = NULL
        FROM expired WHERE j.id = expired.id
        RETURNING j.id, j.queue, j.status
        """,
        limit,
        MAX_BACKOFF_S,
    )


async def purge_done(pool: asyncpg.Pool, older_than_s: float, limit: int = 5000) -> int:
    tag = await pool.execute(
        """
        DELETE FROM jobs WHERE id IN (
            SELECT id FROM jobs
            WHERE status = 'done' AND finished_at < now() - make_interval(secs => $1)
            ORDER BY finished_at LIMIT $2 FOR UPDATE SKIP LOCKED)
        """,
        older_than_s,
        limit,
    )
    return int(tag.split()[-1])


async def get(pool: asyncpg.Pool, job_id: int) -> asyncpg.Record | None:
    return await pool.fetchrow(
        """SELECT id, queue, type, payload, status, priority, attempts, max_attempts, run_at,
                  worker, last_error, idempotency_key, created_at, finished_at
           FROM jobs WHERE id = $1""",
        job_id,
    )


async def list_dead(pool: asyncpg.Pool, queue: str, after: int, limit: int):
    return await pool.fetch(
        """SELECT id, type, payload, attempts, last_error, created_at, finished_at FROM jobs
           WHERE queue = $1 AND status = 'dead' AND id > $2 ORDER BY id LIMIT $3""",
        queue,
        after,
        limit,
    )


async def replay_dead(pool: asyncpg.Pool, queue: str, ids: list[int] | None) -> int:
    """Put dead jobs back with a fresh set of attempts."""
    tag = await pool.execute(
        """UPDATE jobs SET status = 'queued', attempts = 0, run_at = now(), finished_at = NULL
           WHERE queue = $1 AND status = 'dead' AND ($2::bigint[] IS NULL OR id = ANY($2))""",
        queue,
        ids,
    )
    return int(tag.split()[-1])


async def stats(pool: asyncpg.Pool) -> list[asyncpg.Record]:
    """Unfinished and dead jobs per queue. Uses partial indexes only."""
    return await pool.fetch(
        """
        SELECT queue, 'ready' AS state, count(*) AS n,
               extract(epoch FROM now() - min(run_at))::float8 AS oldest_s
        FROM jobs WHERE status = 'queued' AND run_at <= now() GROUP BY queue
        UNION ALL
        SELECT queue, 'scheduled', count(*), NULL
        FROM jobs WHERE status = 'queued' AND run_at > now() GROUP BY queue
        UNION ALL
        SELECT queue, 'running', count(*), NULL FROM jobs WHERE status = 'running' GROUP BY queue
        UNION ALL
        SELECT queue, 'dead', count(*), NULL FROM jobs WHERE status = 'dead' GROUP BY queue
        """
    )
