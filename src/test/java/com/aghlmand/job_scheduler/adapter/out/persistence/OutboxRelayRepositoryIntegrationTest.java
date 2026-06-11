package com.aghlmand.job_scheduler.adapter.out.persistence;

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
 * Integration tests for the relay's outbox SQL against a real PostgreSQL: the {@code FOR UPDATE
 * SKIP LOCKED} unsent claim (oldest-first, batch-limited) and the atomic
 * {@code recordPublishFailures} increment that parks a row once its dispatch attempts reach the cap.
 */
@DataJpaTest
class OutboxRelayRepositoryIntegrationTest extends AbstractPostgresIntegrationTest {

    @Autowired
    private OutboxJpaRepository repository;

    @Autowired
    private EntityManager entityManager;

    /**
     * Insert an outbox row with full control over {@code status}, {@code publish_attempts} and
     * {@code created_at} — all of which the entity maps read-only and {@code now()} would make
     * identical within one transaction, defeating the oldest-first ordering assertions.
     */
    private UUID insertOutbox(String status, int publishAttempts, Instant createdAt) {
        UUID id = UUID.randomUUID();
        entityManager.createNativeQuery("""
                INSERT INTO outbox (id, job_id, occurrence_id, job_type, payload,
                                    status, publish_attempts, scheduled_time, created_at)
                VALUES (:id, :jobId, :occId, :jobType, CAST(:payload AS jsonb),
                        :status, :attempts, :scheduledTime, :createdAt)
                """)
                .setParameter("id", id)
                .setParameter("jobId", UUID.randomUUID())
                .setParameter("occId", UUID.randomUUID())
                .setParameter("jobType", "email.send")
                .setParameter("payload", "{}")
                .setParameter("status", status)
                .setParameter("attempts", publishAttempts)
                .setParameter("scheduledTime", createdAt)
                .setParameter("createdAt", createdAt)
                .executeUpdate();
        entityManager.flush();
        entityManager.clear();
        return id;
    }

    private Object rawColumn(UUID id, String column) {
        return entityManager.createNativeQuery("SELECT " + column + " FROM outbox WHERE id = :id")
                .setParameter("id", id)
                .getSingleResult();
    }

    private boolean exists(UUID id) {
        return !entityManager.createNativeQuery("SELECT id FROM outbox WHERE id = :id")
                .setParameter("id", id)
                .getResultList()
                .isEmpty();
    }

    @Test
    void claimUnsentReturnsNewRowsOldestFirstWithinBatchLimit() {
        Instant base = Instant.now().minus(10, ChronoUnit.MINUTES);
        UUID oldest = insertOutbox("NEW", 0, base);
        UUID middle = insertOutbox("NEW", 0, base.plusSeconds(60));
        insertOutbox("NEW", 0, base.plusSeconds(120));      // newest — beyond the batch of 2

        List<OutboxJpaEntity> claimed = repository.claimUnsent(2);

        assertThat(claimed).extracting(OutboxJpaEntity::getId)
                .containsExactly(oldest, middle);
    }

    @Test
    void claimUnsentSkipsParkedRows() {
        insertOutbox("PARKED", 3, Instant.now().minus(5, ChronoUnit.MINUTES));

        assertThat(repository.claimUnsent(10)).isEmpty();
    }

    @Test
    void recordPublishFailuresBumpsAttemptsBelowCap() {
        UUID id = insertOutbox("NEW", 0, Instant.now());

        repository.recordPublishFailures(List.of(id), 3);

        assertThat(rawColumn(id, "publish_attempts")).isEqualTo(1);
        assertThat(rawColumn(id, "status")).isEqualTo("NEW"); // still retryable
    }

    @Test
    void recordPublishFailuresParksRowOnReachingCap() {
        // Already failed twice; the 3rd failure reaches the cap of 3 and parks it.
        UUID id = insertOutbox("NEW", 2, Instant.now());

        repository.recordPublishFailures(List.of(id), 3);

        assertThat(rawColumn(id, "publish_attempts")).isEqualTo(3);
        assertThat(rawColumn(id, "status")).isEqualTo("PARKED");
    }

    @Test
    void deleteByIdsRemovesOnlyTheGivenRows() {
        UUID keep = insertOutbox("NEW", 0, Instant.now());
        UUID drop = insertOutbox("NEW", 0, Instant.now());

        repository.deleteByIds(List.of(drop));

        assertThat(exists(drop)).isFalse();
        assertThat(exists(keep)).isTrue();
    }
}
