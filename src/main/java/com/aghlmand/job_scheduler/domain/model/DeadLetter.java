package com.aghlmand.job_scheduler.domain.model;

import java.time.Instant;
import java.util.UUID;

/**
 * A job whose execution retries are exhausted, captured for operator attention — pure domain,
 * free of framework concerns. The {@code finalError} is the error of the failing attempt that
 * tipped the job over {@code maxAttempts}; the adapter renders it into the {@code error_trace}
 * column. {@code payload} is carried so the job can later be requeued from the dead letter.
 */
public final class DeadLetter {

    private final UUID jobId;
    private final String payload;
    private final String finalError;   // may be null if the worker reported no detail
    private final Instant lastAttemptAt;

    private DeadLetter(UUID jobId, String payload, String finalError, Instant lastAttemptAt) {
        this.jobId = jobId;
        this.payload = payload;
        this.finalError = finalError;
        this.lastAttemptAt = lastAttemptAt;
    }

    public static DeadLetter forExhaustedJob(UUID jobId, String payload,
                                             String finalError, Instant lastAttemptAt) {
        if (jobId == null) {
            throw new IllegalArgumentException("jobId must not be null");
        }
        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException("payload must not be blank");
        }
        if (lastAttemptAt == null) {
            throw new IllegalArgumentException("lastAttemptAt must not be null");
        }
        return new DeadLetter(jobId, payload, finalError, lastAttemptAt);
    }

    public UUID getJobId()           { return jobId; }
    public String getPayload()       { return payload; }
    public String getFinalError()    { return finalError; }
    public Instant getLastAttemptAt() { return lastAttemptAt; }
}
