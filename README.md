# jobqueue

A distributed job queue in Python. Send work over HTTP, and any number of worker
processes run it in the background, with retries, until it succeeds or lands in a
dead-letter queue.

- **At-least-once delivery:** once the API answers 201, the job survives crashes of
  the API, the workers, Redis and PostgreSQL's server process
- **Visibility timeouts with heartbeats:** a dead worker's jobs go to another worker
- **Retries** with exponential backoff and jitter, then a **dead-letter queue** you
  can inspect and replay
- **Priorities, delayed jobs, per-job timeouts, idempotency keys**
- **Prometheus metrics** and a ready-made Grafana dashboard

PostgreSQL stores every job. Redis only wakes idle workers and may fail safely.
[docs/DESIGN.md](docs/DESIGN.md) explains the design.

## Results

One API process, 8 workers, PostgreSQL (fsync on), Redis and the load generator, all
sharing one 2-vCPU 2.3 GHz Linux VM. Each job is one HTTP request plus 10 ms of
simulated work, sent at a fixed rate for 60 s after a 5 s warm-up.

| Offered load | Completed | Enqueue p50 | Enqueue p99 |
|---|---|---|---|
| 50,000 jobs/min | 49,990 jobs/min | 5 ms | 12 ms |

These are medians of 8 runs; p99 ranged from 9 to 19 ms. There were no errors and no
growing backlog. A shorter ninth run, with a profiler competing for the CPU, had a
35 ms p99. One 40 s run at 70,000 jobs/min also kept up, at 17 ms p99.

Latency counts from when each request was due, so server stalls are not hidden.

**Fault tests**

- 193 workers killed with SIGKILL across 13 runs and 136,000 jobs, with Redis outages
  and dropped database connections: **0 jobs lost**, 457 ran twice, as at-least-once
  delivery allows.
- PostgreSQL stopped with an immediate (crash) shutdown under load: all 28,170
  acknowledged jobs were still there.

## Run it

```sh
docker compose up -d --build
curl localhost:8000/jobs -H 'content-type: application/json' \
  -d '{"type": "flaky", "payload": {"p": 0.5}}'
curl localhost:8000/jobs/1
```

- API docs: http://localhost:8000/docs
- Grafana: http://localhost:3000/d/jobqueue
- More workers: `docker compose up -d --scale worker=16`

## Write a job

```python
from jobqueue import Job, PermanentError, Registry

registry = Registry()

@registry.job("send_email")
async def send_email(job: Job) -> None:   # Plain functions work too.
    if "@" not in job.payload["to"]:
        raise PermanentError("bad address")  # Do not retry.
    await mailer.send(job.payload["to"], idempotency_key=str(job.id))
```

```sh
python -m jobqueue.worker --handlers myapp.jobs:registry --queue default
```

A job can run more than once, so make handlers idempotent. `job.id` helps.

## API

| Request | Does |
|---|---|
| `POST /jobs` | Enqueue one job |
| `POST /jobs/batch` | Enqueue up to 1000, all or nothing |
| `GET /jobs/{id}` | Status, attempts, last error |
| `GET /queues` | Job counts by state |
| `GET /queues/{queue}/dead` | List the dead-letter queue |
| `POST /queues/{queue}/dead/replay` | Retry dead jobs |

## Develop

Needs Python 3.11+, a PostgreSQL to test against, and `redis-server` on the PATH.

```sh
pip install -e '.[dev]'
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/postgres
pytest
CHAOS_JOBS=40000 pytest tests/test_chaos.py -s       # a longer fault test
python -m loadtest.loadtest --rate 50000 --seconds 60  # also needs Redis on :6379
```

## Limitations

- A plain (non-async) handler cannot be stopped when it times out. Its thread runs on.
- PostgreSQL is a single point of failure unless you replicate it.
- A large backlog of future jobs with high priority slows down claiming.
- The API has no authentication.
- Finished jobs are deleted after 7 days.
