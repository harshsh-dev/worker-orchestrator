-- Leader election: the owner holds a lease it renews; a standby takes over when the lease
-- runs out or the owner's session (holding an advisory lock) is gone.
ALTER TABLE wo_owner ADD COLUMN IF NOT EXISTS leader_until TIMESTAMPTZ;
ALTER TABLE wo_owner ADD COLUMN IF NOT EXISTS holder TEXT;
