-- Block executions of multi-block tasks, and sub-block checkpoints of any execution.
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS parent_id   UUID;
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS block       TEXT;
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS checkpoints JSONB NOT NULL DEFAULT '[]'::jsonb;

CREATE INDEX IF NOT EXISTS wo_tasks_parent ON wo_tasks (parent_id) WHERE parent_id IS NOT NULL;

-- Multi-block tasks: plan and per-block progress, overwritten with a full snapshot on change.
-- The few columns beside `record` are for operators and indexes; `record` is the source.
CREATE TABLE IF NOT EXISTS wo_task_graphs (
    id               UUID PRIMARY KEY,
    queue            TEXT NOT NULL,
    state            TEXT NOT NULL,
    idempotency_key  TEXT,
    created_at_ms    BIGINT NOT NULL,
    finished_at_ms   BIGINT,
    record           JSONB NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS wo_task_graphs_idempotency
    ON wo_task_graphs (queue, idempotency_key) WHERE idempotency_key IS NOT NULL;
