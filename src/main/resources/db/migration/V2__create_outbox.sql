-- Transactional outbox.
-- A row is written in the SAME transaction that claims a due job (status -> IN_FLIGHT),
-- closing the dual-write gap. A separate relay publishes each row to RabbitMQ and deletes
-- it on broker confirm; publish_attempts is the DISPATCH retry counter (distinct from the
-- job's execution_attempts).

CREATE TABLE outbox (
    id                 uuid         PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id             uuid         NOT NULL,
    occurrence_id      uuid         NOT NULL,               -- idempotency key for workers
    job_type           text         NOT NULL,              -- RabbitMQ routing key
    payload            jsonb        NOT NULL,               -- opaque to scheduler

    status             varchar(20)  NOT NULL DEFAULT 'NEW'
                       CHECK (status IN ('NEW', 'PARKED')), -- PARKED: dispatch retries exhausted
    publish_attempts   int          NOT NULL DEFAULT 0,     -- DISPATCH retry counter
    scheduled_time     timestamptz  NOT NULL,               -- the occurrence's logical fire time
    created_at         timestamptz  NOT NULL DEFAULT now()
);

-- relay's unsent-scan path (later task)
CREATE INDEX idx_outbox_unsent ON outbox (status, created_at);
