-- Paging: waiting tasks beyond each queue's hot window are kept only here until loaded.
-- `resident`: the orchestrator holds the row in memory. On restart, waiting rows are
-- released (set to false) and loaded again in line.
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS resident BOOLEAN NOT NULL DEFAULT true;

ALTER TABLE wo_task_graphs ADD COLUMN IF NOT EXISTS resident BOOLEAN NOT NULL DEFAULT true;
ALTER TABLE wo_task_graphs ADD COLUMN IF NOT EXISTS priority SMALLINT NOT NULL DEFAULT 0;
ALTER TABLE wo_task_graphs ADD COLUMN IF NOT EXISTS seq BIGINT NOT NULL DEFAULT 0;
ALTER TABLE wo_task_graphs ADD COLUMN IF NOT EXISTS concurrency_key TEXT;
UPDATE wo_task_graphs SET
    priority = coalesce((record->>'priority')::smallint, 0),
    seq = coalesce((record->>'seq')::bigint, 0),
    concurrency_key = record->>'concurrency_key';

-- The next tasks to load: waiting, not in memory, by priority and then submit order.
CREATE INDEX IF NOT EXISTS wo_tasks_paged ON wo_tasks (queue, priority DESC, seq)
    WHERE state = 'queued' AND NOT resident AND parent_id IS NULL AND attempt = 0;
-- Tasks of a key that have not started, in submit order: keeps per-key order.
CREATE INDEX IF NOT EXISTS wo_tasks_unstarted_key ON wo_tasks (queue, concurrency_key, seq)
    WHERE state = 'queued' AND parent_id IS NULL AND attempt = 0
        AND concurrency_key IS NOT NULL;
-- Waiting tasks in memory: released on restart.
CREATE INDEX IF NOT EXISTS wo_tasks_resident_waiting ON wo_tasks (queue)
    WHERE state = 'queued' AND resident AND parent_id IS NULL AND attempt = 0;

CREATE INDEX IF NOT EXISTS wo_task_graphs_paged ON wo_task_graphs (queue, priority DESC, seq)
    WHERE state = 'queued' AND NOT resident;
CREATE INDEX IF NOT EXISTS wo_task_graphs_unstarted_key
    ON wo_task_graphs (queue, concurrency_key, seq)
    WHERE state = 'queued' AND concurrency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS wo_task_graphs_resident_waiting ON wo_task_graphs (queue)
    WHERE state = 'queued' AND resident;
