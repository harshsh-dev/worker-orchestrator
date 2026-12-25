-- Time limits of an execution and their deadlines (see wo_core::Timeouts); null without limits.
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS timeouts JSONB;
