-- Tasks (and multi-block tasks) that failed for good, kept to be looked at and replayed after
-- the task itself is removed. `request` is the submit as it was made.
CREATE TABLE IF NOT EXISTS wo_dead_letters (
    id UUID PRIMARY KEY,
    queue TEXT NOT NULL,
    graph BOOLEAN NOT NULL,
    error TEXT,
    attempts INT NOT NULL,
    created_at_ms BIGINT NOT NULL,
    failed_at_ms BIGINT NOT NULL,
    request JSONB NOT NULL,
    -- Replays made of it, oldest first.
    replays UUID[] NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS wo_dead_letters_queue ON wo_dead_letters (queue, failed_at_ms, id);
CREATE INDEX IF NOT EXISTS wo_dead_letters_age ON wo_dead_letters (failed_at_ms);

-- Lineage: which task a replay was made from.
CREATE TABLE IF NOT EXISTS wo_replays (
    task_id UUID PRIMARY KEY,
    replay_of UUID NOT NULL,
    created_at_ms BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS wo_replays_age ON wo_replays (created_at_ms);
