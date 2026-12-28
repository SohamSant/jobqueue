CREATE TABLE IF NOT EXISTS jobs (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue           text        NOT NULL,
    type            text        NOT NULL,
    payload         jsonb       NOT NULL,
    status          text        NOT NULL DEFAULT 'queued'
                    CHECK (status IN ('queued', 'running', 'done', 'dead')),
    priority        smallint    NOT NULL DEFAULT 0,
    attempts        int         NOT NULL DEFAULT 0,
    max_attempts    int         NOT NULL,
    backoff_s       real        NOT NULL,
    timeout_s       real        NOT NULL,
    run_at          timestamptz NOT NULL,
    -- The lease. A worker may only finish a job while it still holds lease_id.
    lease_id        uuid,
    locked_until    timestamptz,
    worker          text,
    last_error      text,
    idempotency_key text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz
) WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.05);

-- Partial indexes: finished jobs are in none of the hot ones, so claiming stays
-- fast however much history the table holds.
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs (queue, priority DESC, run_at, id)
    WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS jobs_leased ON jobs (locked_until) WHERE status = 'running';
CREATE INDEX IF NOT EXISTS jobs_dead ON jobs (queue, id) WHERE status = 'dead';
CREATE INDEX IF NOT EXISTS jobs_done ON jobs (finished_at) WHERE status = 'done';
CREATE UNIQUE INDEX IF NOT EXISTS jobs_idempotency ON jobs (queue, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
