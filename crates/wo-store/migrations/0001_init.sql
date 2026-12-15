-- Queue configuration.
CREATE TABLE IF NOT EXISTS wo_queues (
    name        TEXT PRIMARY KEY,
    config      JSONB NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per task, overwritten with a full snapshot on every change.
-- Times are milliseconds since the Unix epoch, matching the scheduler's records.
CREATE TABLE IF NOT EXISTS wo_tasks (
    id                UUID PRIMARY KEY,
    queue             TEXT NOT NULL,
    state             TEXT NOT NULL,
    payload           JSONB NOT NULL,
    concurrency_key   TEXT,
    idempotency_key   TEXT,
    priority          SMALLINT NOT NULL,
    attempt           INTEGER NOT NULL,
    max_attempts      INTEGER NOT NULL,
    seq               BIGINT NOT NULL,
    created_at_ms     BIGINT NOT NULL,
    start_deadline_ms BIGINT,
    retry_at_ms       BIGINT,
    lease_token       BIGINT,
    lease_expires_ms  BIGINT,
    cancel_requested  BOOLEAN NOT NULL,
    result            JSONB,
    error             TEXT,
    trace_context     TEXT,
    finished_at_ms    BIGINT,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS wo_tasks_idempotency
    ON wo_tasks (queue, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- For operators: active work per queue.
CREATE INDEX IF NOT EXISTS wo_tasks_active
    ON wo_tasks (queue, state) WHERE state IN ('queued', 'running', 'retry_wait');
