package com.aghlmand.job_scheduler.adapter.out.persistence;

import com.aghlmand.job_scheduler.domain.model.DeadLetter;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.data.jpa.test.autoconfigure.DataJpaTest;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for {@link DeadLetterPersistenceAdapter} against a real PostgreSQL — the part
 * unit tests can't reach: the {@code error_trace} jsonb rendering, the insert, and the DB-defaulted
 * columns ({@code requeue_allowed}, {@code created_at}). The adapter is built by hand from the
 * sliced {@code DataJpaTest} repository so the slice stays minimal (no full context).
 */
@DataJpaTest
class DeadLetterRepositoryIntegrationTest extends AbstractPostgresIntegrationTest {

    private static final Instant LAST_ATTEMPT = Instant.parse("2026-06-11T00:00:00Z");

    @Autowired
    private DeadLetterJpaRepository jpaRepository;

    @Autowired
    private EntityManager entityManager;

    private DeadLetterPersistenceAdapter adapter() {
        return new DeadLetterPersistenceAdapter(jpaRepository, JsonMapper.builder().build());
    }

    /** Persist, then reload from the DB so DB-defaulted columns and the stored jsonb are visible. */
    private DeadLetterJpaEntity saveAndReload(DeadLetter deadLetter) {
        adapter().save(deadLetter);
        entityManager.flush();
        entityManager.clear();
        List<DeadLetterJpaEntity> rows = jpaRepository.findAll();
        assertThat(rows).hasSize(1);
        return rows.get(0);
    }

    @Test
    void persistsDeadLetterWithErrorTraceAsJsonArray() {
        UUID jobId = UUID.randomUUID();

        DeadLetterJpaEntity saved = saveAndReload(
                DeadLetter.forExhaustedJob(jobId, "{\"task\":\"x\"}", "boom", LAST_ATTEMPT));

        assertThat(saved.getJobId()).isEqualTo(jobId);
        assertThat(saved.getErrorTrace()).isEqualTo("[\"boom\"]");
        assertThat(saved.getLastAttemptAt()).isEqualTo(LAST_ATTEMPT);
        // DB-defaulted columns took their defaults.
        assertThat(saved.isRequeueAllowed()).isTrue();
        assertThat(saved.getCreatedAt()).isNotNull();
    }

    @Test
    void nullFinalErrorStoresEmptyJsonArray() {
        DeadLetterJpaEntity saved = saveAndReload(
                DeadLetter.forExhaustedJob(UUID.randomUUID(), "{}", null, LAST_ATTEMPT));

        assertThat(saved.getErrorTrace()).isEqualTo("[]");
    }
}
