package com.aghlmand.job_scheduler.adapter.out.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

interface OutboxJpaRepository extends JpaRepository<OutboxJpaEntity, UUID> {

    /**
     * Claim a batch of unsent rows for dispatch: select {@code NEW} rows oldest-first with
     * {@code FOR UPDATE SKIP LOCKED} so concurrent relays take disjoint rows. The locks are
     * held for the caller's transaction (publish happens while locked). Native because JPQL
     * cannot express {@code SKIP LOCKED}.
     */
    @Query(value = """
            SELECT * FROM outbox
            WHERE  status = 'NEW'
            ORDER  BY created_at ASC
            LIMIT  :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxJpaEntity> claimUnsent(@Param("batchSize") int batchSize);

    /** Delete confirmedIds rows by id. */
    @Modifying(clearAutomatically = true)
    @Query(value = "DELETE FROM outbox WHERE id IN (:ids)", nativeQuery = true)
    void deleteByIds(@Param("ids") Collection<UUID> ids);

    /**
     * Bump {@code publish_attempts} for the given rows and park any that reach the cap so the
     * unsent scan stops retrying them. Native so the increment and the conditional status flip
     * happen in one atomic statement.
     */
    @Modifying(clearAutomatically = true)
    @Query(value = """
            UPDATE outbox
            SET    publish_attempts = publish_attempts + 1,
                   status = CASE WHEN publish_attempts + 1 >= :maxPublishAttempts
                                 THEN 'PARKED' ELSE status END
            WHERE  id IN (:ids)
            """, nativeQuery = true)
    void recordPublishFailures(@Param("ids") Collection<UUID> ids,
                               @Param("maxPublishAttempts") int maxPublishAttempts);
}
