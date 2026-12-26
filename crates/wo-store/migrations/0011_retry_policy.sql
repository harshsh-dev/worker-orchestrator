-- Retry settings of an execution beside its queue's (see wo_core::RetryPolicy); null without.
-- Multi-block tasks keep theirs in wo_task_graphs.record.
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS retry JSONB;
