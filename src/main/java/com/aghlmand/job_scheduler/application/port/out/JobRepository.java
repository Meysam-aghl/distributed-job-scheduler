package com.aghlmand.job_scheduler.application.port.out;

import com.aghlmand.job_scheduler.domain.model.Job;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Outbound port for persisting job definitions. Implemented by a persistence adapter. */
public interface JobRepository {

    /** Persist a new or updated job and return the stored state. */
    Job save(Job job);

    /**
     * Atomically claim up to {@code batchSize} due jobs ({@code ACTIVE} with
     * {@code next_run_at <= now}), transitioning each to {@code IN_FLIGHT} under a lease of
     * {@code leaseMillis}. Uses {@code FOR UPDATE SKIP LOCKED} so concurrent pollers claim
     * disjoint rows. Ordered by the stable {@code scheduled_for} for FIFO fairness.
     *
     * @return the claimed jobs, already transitioned to {@code IN_FLIGHT}.
     */
    List<Job> claimDueJobs(int batchSize, long leaseMillis);

    /** Load a job by id, or empty if none exists. */
    Optional<Job> findById(UUID jobId);

    /**
     * Mark a job {@code COMPLETED} on a successful result. Guarded by {@code status='IN_FLIGHT'}
     * so stale/duplicate results are ignored.
     *
     * @return rows affected (1 if applied, 0 if the job was no longer {@code IN_FLIGHT}).
     */
    int markCompleted(UUID jobId);

    /**
     * Reschedule a failed job for another attempt: back to {@code ACTIVE}, increment
     * {@code execution_attempts}, set {@code next_run_at} to the precomputed backoff time, and
     * record the error. Guarded by {@code status='IN_FLIGHT'}.
     *
     * @return rows affected (1 if applied, 0 if the job was no longer {@code IN_FLIGHT}).
     */
    int rescheduleForRetry(UUID jobId, Instant nextRunAt, String error);

    /**
     * Terminate a job whose execution retries are exhausted: {@code FAILED} with the final
     * error. Guarded by {@code status='IN_FLIGHT'}.
     *
     * @return rows affected (1 if applied, 0 if the job was no longer {@code IN_FLIGHT}).
     */
    int failPermanently(UUID jobId, String error);
}
