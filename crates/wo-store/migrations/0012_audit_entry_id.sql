-- Each audit entry carries the id its action got in the scheduler, so a store write that is
-- retried after an unknown commit outcome stores it once. Older rows have none (NULLs do not
-- conflict).
ALTER TABLE wo_audit ADD COLUMN IF NOT EXISTS entry_id UUID;
CREATE UNIQUE INDEX IF NOT EXISTS wo_audit_entry ON wo_audit (entry_id);
