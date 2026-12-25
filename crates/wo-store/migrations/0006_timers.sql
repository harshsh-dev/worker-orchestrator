-- Durable timers: when a sleeping execution (delayed start or sleep) wakes up.
ALTER TABLE wo_tasks ADD COLUMN IF NOT EXISTS wake_at_ms BIGINT;
