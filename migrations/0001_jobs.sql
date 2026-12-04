CREATE TABLE jobs (
    id               BIGSERIAL PRIMARY KEY,
    queue            TEXT        NOT NULL,
    payload          BYTEA       NOT NULL,
    state            TEXT        NOT NULL CHECK (state IN ('ready', 'leased', 'done', 'dead')),
    run_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    attempts         INT         NOT NULL DEFAULT 0,
    max_attempts     INT         NOT NULL CHECK (max_attempts > 0),
    backoff_base_ms  BIGINT      NOT NULL,
    backoff_cap_ms   BIGINT      NOT NULL,
    lease_token      UUID,
    lease_expires_at TIMESTAMPTZ,
    idempotency_key  TEXT,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at      TIMESTAMPTZ
);

-- Lease scans only due ready jobs of one queue, oldest first.
CREATE INDEX jobs_ready_idx ON jobs (queue, run_at, id) WHERE state = 'ready';
-- Reaper scans only leased jobs by expiry.
CREATE INDEX jobs_leased_idx ON jobs (lease_expires_at) WHERE state = 'leased';
-- Retention scans finished jobs by age.
CREATE INDEX jobs_finished_idx ON jobs (finished_at) WHERE state IN ('done', 'dead');
-- One job per (queue, idempotency key).
CREATE UNIQUE INDEX jobs_idempotency_idx ON jobs (queue, idempotency_key) WHERE idempotency_key IS NOT NULL;
