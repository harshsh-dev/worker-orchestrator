-- One row: which orchestrator owns this database. Starting one raises the epoch, and every
-- write checks it, so an orchestrator that was replaced can no longer write.
CREATE TABLE IF NOT EXISTS wo_owner (
    only_row  BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (only_row),
    epoch     BIGINT NOT NULL,
    since     TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO wo_owner (epoch) VALUES (0) ON CONFLICT DO NOTHING;
