-- Job definitions table.
-- Enums stored as VARCHAR + CHECK (less JPA friction than native PG enums).
-- The full poller column set is created now so the table is stable for later tasks,
-- even though the create-job API only populates a subset.

CREATE TABLE jobs (
    id                 uuid         PRIMARY KEY,
    name               text         NOT NULL,
    job_type           text         NOT NULL,
    payload            jsonb        NOT NULL,

    status             varchar(20)  NOT NULL DEFAULT 'ACTIVE'
                       CHECK (status IN ('ACTIVE', 'IN_FLIGHT', 'COMPLETED', 'FAILED', 'PAUSED')),
    next_run_at        timestamptz  NOT NULL,               -- mutates (poll predicate / retry backoff)
    scheduled_for      timestamptz  NOT NULL,               -- stable FIFO ordering key
    claim_expires_at   timestamptz,                         -- lease while IN_FLIGHT
    delivery_attempts  int          NOT NULL DEFAULT 0,     -- lease-recovery redeliveries (NOT execution failures)

    -- execution retry policy --
    execution_attempts int          NOT NULL DEFAULT 0,
    max_attempts       int          NOT NULL DEFAULT 5,
    backoff_base_ms    bigint        NOT NULL DEFAULT 1000,
    backoff_max_ms     bigint,
    last_status        varchar(20),
    last_error         text,

    version            bigint       NOT NULL DEFAULT 0,     -- reserved for optimistic lock (later)
    created_at         timestamptz  NOT NULL DEFAULT now(),
    updated_at         timestamptz  NOT NULL DEFAULT now()
);

-- hot poll path (later tasks)
CREATE INDEX idx_jobs_due ON jobs (status, next_run_at);

-- lease recovery sweep (later tasks)
CREATE INDEX idx_jobs_inflight ON jobs (status, claim_expires_at) WHERE status = 'IN_FLIGHT';
