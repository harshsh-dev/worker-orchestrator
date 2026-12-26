-- Operator actions on queues (pause, drain, resume): who, when, why, and the state after.
-- Kept until deleted by hand.
CREATE TABLE IF NOT EXISTS wo_audit (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    at_ms BIGINT NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    queue TEXT NOT NULL,
    reason TEXT,
    paused BOOLEAN NOT NULL,
    reject_submits BOOLEAN NOT NULL
);
CREATE INDEX IF NOT EXISTS wo_audit_queue ON wo_audit (queue, id);
