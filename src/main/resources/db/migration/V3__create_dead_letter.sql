-- Operator-facing dead letter for EXECUTION-exhausted jobs.
-- Written in the SAME transaction that marks a job FAILED once its execution_attempts are
-- exhausted (distinct from the outbox's dispatch retries / PARKED rows). See architecture §5.

CREATE TABLE job_dead_letter (
    id               uuid         PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id           uuid         NOT NULL,
    payload          jsonb        NOT NULL,                  -- opaque job payload, for requeue
    error_trace      jsonb        NOT NULL,                  -- failure(s) leading to exhaustion
    last_attempt_at  timestamptz  NOT NULL,
    requeue_allowed  boolean      NOT NULL DEFAULT true,
    created_at       timestamptz  NOT NULL DEFAULT now()
);

CREATE INDEX idx_job_dead_letter_job ON job_dead_letter (job_id);
