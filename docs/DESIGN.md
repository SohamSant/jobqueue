# Design

## What each part is for

- **PostgreSQL holds every job** and decides who runs what. If a job is not
  committed there, it does not exist.
- **Redis only wakes idle workers.** It holds tokens, never job data. If Redis dies,
  workers poll once a second instead.
- **Workers are identical** and never talk to each other. Each one also looks for
  expired leases, so there is no scheduler process whose failure would stop the system.

Keeping the jobs in both stores would need a write to each, and a crash between the
two could lose or invent a job. Here, a crash after the commit only loses a wake-up.

Why not PostgreSQL's own `NOTIFY`? It takes a database-wide lock at commit, which
serializes commits when every enqueue sends one.

## Life of a job

```
            claim                 success
  queued ----------->  running  ----------->  done
    ^                   |   |
    |  failed, or lease |   |  out of attempts,
    +--- expired -------+   +-- or PermanentError -->  dead (the DLQ)
      (wait: backoff)
```

**Claiming** uses `SELECT ... FOR UPDATE SKIP LOCKED`. Each worker locks the rows it
picks and skips those others have locked, so workers never wait for one another or
get the same job.

## At-least-once delivery

A claim sets `locked_until`, the visibility timeout. The worker keeps extending it
with heartbeats. If the worker dies the heartbeats stop, the time passes, and any
worker puts the job back.

**Why not exactly once?** A worker can finish the work and die before saying so.
Nobody can tell that apart from dying before the work, so the job has to run again.
Handlers must therefore be idempotent, and `job.id` is a stable key for that.

**A slow worker cannot corrupt a result.** Suppose a worker freezes, loses its lease,
and wakes up after another worker has taken the job. Every claim creates a new
`lease_id`, and results are saved only `WHERE lease_id = <mine>`, so the late result
is ignored. This is a fencing token.

## Retries

The delay is `backoff_s * 2^(attempt - 1)`, at most an hour, times a random 0.5 to 1.
Without the randomness, jobs that failed together in an outage would all return
together and could cause the next one.

A crash counts as an attempt. Otherwise a job that kills its worker would keep doing
so forever. A normal shutdown does not count: unfinished jobs are handed straight back.

## Throughput

- **Group commit on enqueue** (`batcher.py`): requests that arrive during one INSERT
  share the next. On the test machine, p99 at 50K jobs/min went from 32 ms or more
  to under 20 ms.
- **Batched results:** a worker saves everything that finished during its last UPDATE
  in one statement.
- **Partial indexes** cover only queued, running or dead jobs, so finished ones do not
  slow down claiming.

## A bug the chaos test found

One run in several stalled with jobs that were finished but never marked done. When a
connection died while being returned to the pool, asyncpg raised an exception type the
worker did not catch. That ended the task that saves results, while the heartbeat task
kept extending the leases, so the jobs stayed locked forever.

The exception is now retried. More importantly, a worker now exits if any of its
background tasks dies. A crashed worker is safe here; a half-working one is not.

## What I would do next

- Move old jobs out by dropping partitions instead of DELETE
- Per-queue rate and concurrency limits
- Recurring (cron) jobs
- Let one worker serve several queues
