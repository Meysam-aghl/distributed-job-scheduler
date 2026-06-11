package com.aghlmand.job_scheduler.domain.model;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * Guards the idempotency contract of {@link OutboxMessage#deriveOccurrenceId}: the
 * {@code occurrenceId} must be a pure function of {@code (jobId, scheduledFor, executionAttempts)}
 * so that a recovery re-dispatch of the same attempt is deduped while a genuine retry re-runs.
 */
class OutboxMessageTest {

    private static final UUID JOB_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final Instant SCHEDULED_FOR = Instant.parse("2026-06-09T00:00:00Z");

    private static Job jobWithAttempts(UUID id, Instant scheduledFor, int executionAttempts) {
        return Job.rehydrate(id, "name", "email.send", "{}",
                JobStatus.IN_FLIGHT, scheduledFor, scheduledFor,
                executionAttempts, 5, 1000L, null,
                SCHEDULED_FOR, SCHEDULED_FOR);
    }

    @Test
    void sameAttemptYieldsSameOccurrenceId() {
        Job job = jobWithAttempts(JOB_ID, SCHEDULED_FOR, 0);

        UUID first = OutboxMessage.forClaimedJob(job).getOccurrenceId();
        UUID second = OutboxMessage.forClaimedJob(job).getOccurrenceId();

        assertEquals(first, second, "re-dispatch of the same attempt must reproduce the id");
    }

    @Test
    void bumpedExecutionAttemptsYieldsDifferentOccurrenceId() {
        UUID attempt0 = OutboxMessage.forClaimedJob(jobWithAttempts(JOB_ID, SCHEDULED_FOR, 0)).getOccurrenceId();
        UUID attempt1 = OutboxMessage.forClaimedJob(jobWithAttempts(JOB_ID, SCHEDULED_FOR, 1)).getOccurrenceId();

        assertNotEquals(attempt0, attempt1, "a genuine retry must produce a fresh id");
    }

    @Test
    void differentJobsYieldDifferentOccurrenceIds() {
        UUID idA = OutboxMessage.forClaimedJob(
                jobWithAttempts(UUID.fromString("00000000-0000-0000-0000-0000000000aa"), SCHEDULED_FOR, 0)).getOccurrenceId();
        UUID idB = OutboxMessage.forClaimedJob(
                jobWithAttempts(UUID.fromString("00000000-0000-0000-0000-0000000000bb"), SCHEDULED_FOR, 0)).getOccurrenceId();

        assertNotEquals(idA, idB);
    }

    @Test
    void differentScheduledForYieldsDifferentOccurrenceId() {
        UUID early = OutboxMessage.forClaimedJob(
                jobWithAttempts(JOB_ID, Instant.parse("2026-06-09T00:00:00Z"), 0)).getOccurrenceId();
        UUID later = OutboxMessage.forClaimedJob(
                jobWithAttempts(JOB_ID, Instant.parse("2026-06-10T00:00:00Z"), 0)).getOccurrenceId();

        assertNotEquals(early, later);
    }
}
