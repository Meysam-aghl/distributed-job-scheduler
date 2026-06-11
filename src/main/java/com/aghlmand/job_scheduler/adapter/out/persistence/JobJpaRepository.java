package com.aghlmand.job_scheduler.adapter.out.persistence;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

interface JobJpaRepository extends JpaRepository<JobJpaEntity, UUID> {

    /**
     * Atomic claim: select due rows with {@code FOR UPDATE SKIP LOCKED} and transition them
     * to {@code IN_FLIGHT} under a lease in one statement, returning the updated rows.
     * Concurrent pollers skip each other's locked rows and claim disjoint sets. Uses the DB
     * clock ({@code now()}) so multiple instances agree on what is due. Native because JPQL
     * cannot express {@code SKIP LOCKED} / {@code RETURNING}.
     */
    @Query(value = """
            UPDATE jobs
            SET    status = 'IN_FLIGHT',
                   claim_expires_at = now() + (:leaseMillis * interval '1 millisecond'),
                   updated_at = now()
            WHERE  id IN (
                SELECT id FROM jobs
                WHERE  status = 'ACTIVE' AND next_run_at <= now()
                ORDER  BY scheduled_for ASC
                LIMIT  :batchSize
                FOR UPDATE SKIP LOCKED
            )
            RETURNING *
            """, nativeQuery = true)
    List<JobJpaEntity> claimDueJobs(@Param("batchSize") int batchSize,
                                    @Param("leaseMillis") long leaseMillis);

    /**
     * Mark a job completed on a successful result. The {@code status='IN_FLIGHT'} guard makes
     * this idempotent: a duplicate result or a job already advanced elsewhere matches 0 rows.
     */
    @Modifying(clearAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET    status = 'COMPLETED',
                   last_status = 'SUCCEEDED',
                   claim_expires_at = NULL,
                   updated_at = now()
            WHERE  id = :jobId AND status = 'IN_FLIGHT'
            """, nativeQuery = true)
    int markCompleted(@Param("jobId") UUID jobId);

    /**
     * Reschedule a failed job for another attempt. {@code next_run_at} is the backoff time the
     * domain {@code RetryPolicy} computed; the attempt counter is bumped here. Guarded by
     * {@code status='IN_FLIGHT'}.
     */
    @Modifying(clearAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET    status = 'ACTIVE',
                   execution_attempts = execution_attempts + 1,
                   next_run_at = :nextRunAt,
                   last_status = 'FAILED',
                   last_error = :error,
                   claim_expires_at = NULL,
                   updated_at = now()
            WHERE  id = :jobId AND status = 'IN_FLIGHT'
            """, nativeQuery = true)
    int rescheduleForRetry(@Param("jobId") UUID jobId,
                           @Param("nextRunAt") Instant nextRunAt,
                           @Param("error") String error);

    /** Terminate a job whose retries are exhausted. Guarded by {@code status='IN_FLIGHT'}. */
    @Modifying(clearAutomatically = true)
    @Query(value = """
            UPDATE jobs
            SET    status = 'FAILED',
                   last_status = 'FAILED',
                   last_error = :error,
                   claim_expires_at = NULL,
                   updated_at = now()
            WHERE  id = :jobId AND status = 'IN_FLIGHT'
            """, nativeQuery = true)
    int failPermanently(@Param("jobId") UUID jobId, @Param("error") String error);
}
