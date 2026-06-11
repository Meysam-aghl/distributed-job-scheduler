package com.aghlmand.job_scheduler.adapter.out.persistence;

import com.aghlmand.job_scheduler.domain.model.JobStatus;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for the atomic claim and the {@code IN_FLIGHT}-guarded result updates against
 * a real PostgreSQL. These cover the SQL that unit tests can't reach: the {@code FOR UPDATE SKIP
 * LOCKED} claim predicate/ordering/lease, and the guards that make the result path idempotent.
 */
@DataJpaTest
class JobClaimRepositoryIntegrationTest extends AbstractPostgresIntegrationTest {

    @Autowired
    private JobJpaRepository repository;

    @Autowired
    private EntityManager entityManager;

    private static final long LEASE_MS = 30_000L;

    private UUID insertJob(JobStatus status, Instant nextRunAt, Instant scheduledFor) {
        UUID id = UUID.randomUUID();
        JobJpaEntity entity = new JobJpaEntity(
                id, "name", "email.send", "{}",
                status, nextRunAt, scheduledFor,
                0, 5, 1000L, null,
                Instant.now(), Instant.now());
        entityManager.persist(entity);
        entityManager.flush();
        // Detach so the native claim hydrates fresh rows instead of returning the cached instance
        // (the poller runs in its own session in production, where no stale copy is held).
        entityManager.clear();
        return id;
    }

    private static Instant pastDue() {
        return Instant.now().minus(1, ChronoUnit.MINUTES);
    }

    private static Instant future() {
        return Instant.now().plus(1, ChronoUnit.HOURS);
    }

    /** Reads a column the entity doesn't map (e.g. claim_expires_at, status) straight from the row. */
    private Object rawColumn(UUID id, String column) {
        return entityManager.createNativeQuery("SELECT " + column + " FROM jobs WHERE id = :id")
                .setParameter("id", id)
                .getSingleResult();
    }

    @Test
    void claimsOnlyDueActiveJobsAndLeasesThem() {
        UUID due = insertJob(JobStatus.ACTIVE, pastDue(), pastDue());
        insertJob(JobStatus.ACTIVE, future(), future());          // not yet due
        insertJob(JobStatus.COMPLETED, pastDue(), pastDue());     // due but not ACTIVE

        List<JobJpaEntity> claimed = repository.claimDueJobs(10, LEASE_MS);

        assertThat(claimed).extracting(JobJpaEntity::getId).containsExactly(due);
        assertThat(claimed.get(0).getStatus()).isEqualTo(JobStatus.IN_FLIGHT);
        // The lease was stamped on the claimed row.
        assertThat(rawColumn(due, "claim_expires_at")).isNotNull();
    }

    @Test
    void respectsBatchSizeLimit() {
        insertJob(JobStatus.ACTIVE, pastDue(), pastDue());
        insertJob(JobStatus.ACTIVE, pastDue(), pastDue());
        insertJob(JobStatus.ACTIVE, pastDue(), pastDue());

        assertThat(repository.claimDueJobs(2, LEASE_MS)).hasSize(2);
    }

    @Test
    void ordersByScheduledForNotInsertionOrder() {
        Instant base = pastDue();
        // Insert out of order; the earliest scheduled_for must be claimed first.
        insertJob(JobStatus.ACTIVE, base, base.plusSeconds(30));
        UUID earliest = insertJob(JobStatus.ACTIVE, base, base.minusSeconds(30));
        insertJob(JobStatus.ACTIVE, base, base.plusSeconds(10));

        List<JobJpaEntity> claimed = repository.claimDueJobs(1, LEASE_MS);

        assertThat(claimed).extracting(JobJpaEntity::getId).containsExactly(earliest);
    }

    @Test
    void markCompletedOnlyAppliesWhileInFlight() {
        UUID id = insertJob(JobStatus.ACTIVE, pastDue(), pastDue());

        // Not IN_FLIGHT yet -> guard blocks it.
        assertThat(repository.markCompleted(id)).isZero();
        assertThat(rawColumn(id, "status")).isEqualTo("ACTIVE");

        repository.claimDueJobs(10, LEASE_MS); // -> IN_FLIGHT

        assertThat(repository.markCompleted(id)).isEqualTo(1);
        assertThat(rawColumn(id, "status")).isEqualTo("COMPLETED");
        // A duplicate result is now a no-op.
        assertThat(repository.markCompleted(id)).isZero();
    }

    @Test
    void rescheduleForRetryBumpsAttemptsAndReactivates() {
        UUID id = insertJob(JobStatus.ACTIVE, pastDue(), pastDue());
        repository.claimDueJobs(10, LEASE_MS);
        Instant nextRun = Instant.now().plus(5, ChronoUnit.MINUTES);

        assertThat(repository.rescheduleForRetry(id, nextRun, "boom")).isEqualTo(1);

        entityManager.clear();
        JobJpaEntity reread = repository.findById(id).orElseThrow();
        assertThat(reread.getStatus()).isEqualTo(JobStatus.ACTIVE);
        assertThat(reread.getExecutionAttempts()).isEqualTo(1);
        assertThat(rawColumn(id, "last_error")).isEqualTo("boom");
        // Guard: with the job back to ACTIVE, a second reschedule is ignored.
        assertThat(repository.rescheduleForRetry(id, nextRun, "boom")).isZero();
    }

    @Test
    void failPermanentlyOnlyAppliesWhileInFlight() {
        UUID id = insertJob(JobStatus.ACTIVE, pastDue(), pastDue());

        assertThat(repository.failPermanently(id, "dead")).isZero();

        repository.claimDueJobs(10, LEASE_MS);
        assertThat(repository.failPermanently(id, "dead")).isEqualTo(1);
        assertThat(rawColumn(id, "status")).isEqualTo("FAILED");
    }
}
