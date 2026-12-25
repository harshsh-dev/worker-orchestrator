-- Idempotency keys of tasks removed after their retention: what a repeated submit returns
-- instead of running the task again, until `expires_at_ms`.
CREATE TABLE IF NOT EXISTS wo_idempotency (
    queue            TEXT NOT NULL,
    idempotency_key  TEXT NOT NULL,
    -- Tasks with and without a plan have separate keys.
    graph            BOOLEAN NOT NULL,
    task_id          UUID NOT NULL,
    state            TEXT NOT NULL,
    attempt          INTEGER NOT NULL,
    max_attempts     INTEGER NOT NULL,
    priority         SMALLINT NOT NULL,
    created_at_ms    BIGINT NOT NULL,
    finished_at_ms   BIGINT NOT NULL,
    expires_at_ms    BIGINT NOT NULL,
    PRIMARY KEY (queue, idempotency_key, graph)
);

CREATE INDEX IF NOT EXISTS wo_idempotency_expires ON wo_idempotency (expires_at_ms);

-- A task's own idempotency TTL, overriding its queue's.
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS idempotency_ttl_ms BIGINT;
