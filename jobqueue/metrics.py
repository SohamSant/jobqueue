from prometheus_client import Counter, Gauge, Histogram

_FAST = (0.001, 0.0025, 0.005, 0.01, 0.015, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5)
_SLOW = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300)

ENQUEUED = Counter("jobqueue_enqueued_total", "Jobs accepted", ["queue"])
ENQUEUE_SECONDS = Histogram(
    "jobqueue_enqueue_seconds", "Time to durably store an enqueue request", buckets=_FAST
)
DEPTH = Gauge("jobqueue_depth", "Jobs by state", ["queue", "state"])
OLDEST = Gauge("jobqueue_oldest_ready_seconds", "Age of the oldest job ready to run", ["queue"])

# outcome: done | retry | dead | lost_lease
PROCESSED = Counter("jobqueue_attempts_total", "Finished attempts", ["queue", "type", "outcome"])
RUN_SECONDS = Histogram("jobqueue_run_seconds", "Handler time", ["queue", "type"], buckets=_SLOW)
WAIT_SECONDS = Histogram(
    "jobqueue_wait_seconds", "Time from ready to started", ["queue"], buckets=_SLOW
)
RUNNING = Gauge("jobqueue_running", "Jobs running in this worker", ["queue"])
REAPED = Counter("jobqueue_expired_leases_total", "Recovered jobs", ["queue", "status"])
