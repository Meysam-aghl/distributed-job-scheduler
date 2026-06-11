package com.aghlmand.job_scheduler.domain.model;

import java.time.Instant;
import java.util.UUID;

/**
 * A pending dispatch — the durable record that a job occurrence must be published to the
 * broker. Minted when a due {@link Job} is claimed and written to the outbox in the same
 * transaction as the {@code ACTIVE → IN_FLIGHT} transition. The relay later publishes it
 * and deletes it on broker confirm. Pure domain — no framework concerns.
 *
 * <p>{@code occurrenceId} is the idempotency key workers dedupe on, since delivery is
 * at-least-once.
 *
 * <p>Two shapes share this type:
 * <ul>
 *   <li>{@link #forClaimedJob(Job)} — a freshly minted message not yet persisted; its
 *       {@code id} is {@code null} (the store assigns it) and {@code publishAttempts} is 0.</li>
 *   <li>{@link #existing} — a row read back by the relay for publishing; it carries the
 *       stored {@code id} (used as the broker correlation id) and the current
 *       {@code publishAttempts} (the dispatch retry counter).</li>
 * </ul>
 */
public final class OutboxMessage {

    private final UUID id;               // null until persisted; the relay's correlation key
    private final UUID jobId;
    private final UUID occurrenceId;
    private final String jobType;        // RabbitMQ routing key
    private final String payload;        // opaque raw JSON
    private final Instant scheduledTime;
    private final int publishAttempts;   // DISPATCH retry counter (distinct from execution_attempts)

    private OutboxMessage(UUID id, UUID jobId, UUID occurrenceId, String jobType,
                          String payload, Instant scheduledTime, int publishAttempts) {
        this.id = id;
        this.jobId = jobId;
        this.occurrenceId = occurrenceId;
        this.jobType = jobType;
        this.payload = payload;
        this.scheduledTime = scheduledTime;
        this.publishAttempts = publishAttempts;
    }

    /**
     * Build the outbox entry for a freshly claimed job occurrence, minting a new
     * {@code occurrenceId}. {@code scheduledTime} uses the job's stable {@code scheduledFor}
     * so the occurrence carries a consistent logical fire time. Not yet persisted, so its
     * {@code id} is {@code null} and {@code publishAttempts} is 0.
     */
    public static OutboxMessage forClaimedJob(Job job) {
        return new OutboxMessage(
                null,
                job.getId(),
                UUID.randomUUID(),
                job.getJobType(),
                job.getPayload(),
                job.getScheduledFor(),
                0);
    }

    /** Reconstruct a persisted outbox row read back by the relay (with its id and counter). */
    public static OutboxMessage existing(UUID id, UUID jobId, UUID occurrenceId, String jobType,
                                         String payload, Instant scheduledTime, int publishAttempts) {
        return new OutboxMessage(id, jobId, occurrenceId, jobType, payload, scheduledTime, publishAttempts);
    }

    public UUID getId()               { return id; }
    public UUID getJobId()            { return jobId; }
    public UUID getOccurrenceId()     { return occurrenceId; }
    public String getJobType()        { return jobType; }
    public String getPayload()        { return payload; }
    public Instant getScheduledTime() { return scheduledTime; }
    public int getPublishAttempts()   { return publishAttempts; }
}
