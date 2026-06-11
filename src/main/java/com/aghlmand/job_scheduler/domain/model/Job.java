package com.aghlmand.job_scheduler.domain.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Job definition aggregate — pure domain, free of any framework concerns.
 *
 * <p>Every job is a RETRY job: it must succeed, and on execution failure it is
 * rescheduled with backoff until {@code maxAttempts} are exhausted, after which it is
 * dead-lettered.
 *
 * <p>Instances are created either by {@link #create} (a brand-new job, with invariants
 * enforced) or by {@link #rehydrate} (reconstructing a previously persisted job).
 */
public final class Job {

    private static final int    DEFAULT_MAX_ATTEMPTS   = 5;
    private static final long   DEFAULT_BACKOFF_BASE_MS = 1000L;

    private final UUID id;
    private final String name;
    private final String jobType;
    private final String payload;            // opaque raw JSON
    private final JobStatus status;
    private final Instant nextRunAt;
    private final Instant scheduledFor;
    private final int executionAttempts;
    private final int maxAttempts;
    private final long backoffBaseMs;
    private final Long backoffMaxMs;
    private final Instant createdAt;
    private final Instant updatedAt;

    private Job(UUID id, String name, String jobType, String payload,
                JobStatus status, Instant nextRunAt, Instant scheduledFor,
                int executionAttempts, int maxAttempts, long backoffBaseMs, Long backoffMaxMs,
                Instant createdAt, Instant updatedAt) {
        this.id = id;
        this.name = name;
        this.jobType = jobType;
        this.payload = payload;
        this.status = status;
        this.nextRunAt = nextRunAt;
        this.scheduledFor = scheduledFor;
        this.executionAttempts = executionAttempts;
        this.maxAttempts = maxAttempts;
        this.backoffBaseMs = backoffBaseMs;
        this.backoffMaxMs = backoffMaxMs;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    /**
     * Create a new {@code ACTIVE} job, enforcing the retry-policy invariants.
     * Nullable retry fields fall back to sensible defaults.
     *
     * @param firstRunAt when the job should first become due; {@code null} means now.
     */
    public static Job create(String name, String jobType, String payload,
                             Integer maxAttempts, Long backoffBaseMs, Long backoffMaxMs,
                             Instant firstRunAt) {
        requireText(name, "name");
        requireText(jobType, "jobType");
        requireText(payload, "payload");

        int  resolvedMaxAttempts = maxAttempts   != null ? maxAttempts   : DEFAULT_MAX_ATTEMPTS;
        long resolvedBackoffBase = backoffBaseMs != null ? backoffBaseMs : DEFAULT_BACKOFF_BASE_MS;

        if (resolvedMaxAttempts <= 0) {
            throw new IllegalArgumentException("maxAttempts must be > 0");
        }
        if (resolvedBackoffBase <= 0) {
            throw new IllegalArgumentException("backoffBaseMs must be > 0");
        }
        if (backoffMaxMs != null && backoffMaxMs <= 0) {
            throw new IllegalArgumentException("backoffMaxMs must be positive when provided");
        }

        Instant now   = Instant.now();
        Instant runAt = firstRunAt != null ? firstRunAt : now;

        return new Job(
                UUID.randomUUID(), name, jobType, payload,
                JobStatus.ACTIVE, runAt, runAt,
                0, resolvedMaxAttempts, resolvedBackoffBase, backoffMaxMs,
                now, now);
    }

    /** Reconstruct a job from persisted state (no invariant checks / no clock reads). */
    public static Job rehydrate(UUID id, String name, String jobType, String payload,
                                JobStatus status, Instant nextRunAt, Instant scheduledFor,
                                int executionAttempts, int maxAttempts, long backoffBaseMs, Long backoffMaxMs,
                                Instant createdAt, Instant updatedAt) {
        return new Job(id, name, jobType, payload, status, nextRunAt, scheduledFor,
                executionAttempts, maxAttempts, backoffBaseMs, backoffMaxMs, createdAt, updatedAt);
    }

    private static void requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
    }

    public UUID getId()                 { return id; }
    public String getName()             { return name; }
    public String getJobType()          { return jobType; }
    public String getPayload()          { return payload; }
    public JobStatus getStatus()        { return status; }
    public Instant getNextRunAt()       { return nextRunAt; }
    public Instant getScheduledFor()    { return scheduledFor; }
    public int getExecutionAttempts()   { return executionAttempts; }
    public int getMaxAttempts()         { return maxAttempts; }
    public long getBackoffBaseMs()      { return backoffBaseMs; }
    public Long getBackoffMaxMs()       { return backoffMaxMs; }
    public Instant getCreatedAt()       { return createdAt; }
    public Instant getUpdatedAt()       { return updatedAt; }
}
