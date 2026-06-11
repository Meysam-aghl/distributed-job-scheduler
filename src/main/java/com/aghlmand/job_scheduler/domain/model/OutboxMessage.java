package com.aghlmand.job_scheduler.domain.model;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

/**
 * A pending dispatch — the durable record that a job occurrence must be published to the
 * broker. Minted when a due {@link Job} is claimed and written to the outbox in the same
 * transaction as the {@code ACTIVE → IN_FLIGHT} transition. The relay later publishes it
 * and deletes it on broker confirm. Pure domain — no framework concerns.
 *
 * <p>{@code occurrenceId} is the idempotency key workers dedupe on, since delivery is
 * at-least-once. It is <strong>deterministically derived</strong> from
 * {@code (jobId, scheduledFor, executionAttempts)} — never random — so that any re-dispatch
 * of the <em>same logical execution attempt</em> reproduces the <em>same</em> id:
 * <ul>
 *   <li>A lease-expiry recovery re-dispatches the same attempt ({@code executionAttempts}
 *       unchanged) → same {@code occurrenceId} → a worker that already ran it drops the
 *       dupe instead of executing twice.</li>
 *   <li>A genuine execution failure bumps {@code executionAttempts} → a new
 *       {@code occurrenceId} → the worker treats it as a fresh attempt and re-runs.</li>
 * </ul>
 * This only prevents lost-result reprocessing if the recovery sweep does <em>not</em> count
 * lease-expiry as an execution failure (it must leave {@code executionAttempts} untouched and
 * bound runaway redeliveries with a separate {@code delivery_attempts} counter).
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
     * Build the outbox entry for a freshly claimed job occurrence, deterministically deriving
     * its {@code occurrenceId} from the job's identity, stable {@code scheduledFor}, and current
     * {@code executionAttempts} (see {@link #deriveOccurrenceId}). {@code scheduledTime} uses the
     * job's stable {@code scheduledFor} so the occurrence carries a consistent logical fire time.
     * Not yet persisted, so its {@code id} is {@code null} and {@code publishAttempts} is 0.
     */
    public static OutboxMessage forClaimedJob(Job job) {
        return new OutboxMessage(
                null,
                job.getId(),
                deriveOccurrenceId(job.getId(), job.getScheduledFor(), job.getExecutionAttempts()),
                job.getJobType(),
                job.getPayload(),
                job.getScheduledFor(),
                0);
    }

    /**
     * Derive the stable, deterministic {@code occurrenceId} for one logical execution attempt.
     * The same {@code (jobId, scheduledFor, executionAttempts)} always yields the same UUID, so a
     * recovery re-dispatch of an attempt a worker already ran carries the same key and is deduped;
     * a genuine retry (which bumps {@code executionAttempts}) yields a new key and re-runs.
     *
     * <p>Uses a name-based (type-3) UUID over a canonical string. Not cryptographic — it is only
     * an idempotency key, and equal inputs must map to equal outputs across instances and restarts.
     */
    static UUID deriveOccurrenceId(UUID jobId, Instant scheduledFor, int executionAttempts) {
        String canonical = "job-occurrence:" + jobId + ':' + scheduledFor.toEpochMilli()
                + ':' + executionAttempts;
        return UUID.nameUUIDFromBytes(canonical.getBytes(StandardCharsets.UTF_8));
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
