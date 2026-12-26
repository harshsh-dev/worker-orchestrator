-- Dynamic fan-out: the execution that spawned a child task, and the groups of children an
-- execution spawned with their counts (see wo_core::SpawnedBy and wo_core::ChildGroup).
-- Null without. Multi-block tasks keep their link in wo_task_graphs.record.
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS spawned_by JSONB;
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS children JSONB;
