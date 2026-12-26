-- Named downstream systems with a rate limit, shared by queues.
CREATE TABLE IF NOT EXISTS wo_resources (
    name TEXT PRIMARY KEY,
    config JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
