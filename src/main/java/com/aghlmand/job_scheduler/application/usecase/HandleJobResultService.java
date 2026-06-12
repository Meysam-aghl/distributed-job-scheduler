package com.aghlmand.job_scheduler.application.usecase;

import com.aghlmand.job_scheduler.application.port.in.ExecutionOutcome;
import com.aghlmand.job_scheduler.application.port.in.HandleJobResultUseCase;
import com.aghlmand.job_scheduler.application.port.in.JobResultCommand;
import com.aghlmand.job_scheduler.application.port.out.DeadLetterRepository;
import com.aghlmand.job_scheduler.application.port.out.JobRepository;
import com.aghlmand.job_scheduler.application.port.out.TransactionRunner;
import com.aghlmand.job_scheduler.domain.model.DeadLetter;
import com.aghlmand.job_scheduler.domain.model.Job;
import com.aghlmand.job_scheduler.domain.model.JobStatus;
import com.aghlmand.job_scheduler.domain.service.RetryPolicy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Optional;

/**
 * Interactor for {@link HandleJobResultUseCase}. Loads the job, and — only while it is still
 * {@code IN_FLIGHT} — applies the result: {@code COMPLETED} on success, or (using the pure
 * {@link RetryPolicy}) a backoff reschedule or terminal {@code FAILED} on failure. The decision
 * is computed in the domain; the write is a guarded conditional update, so duplicate results or
 * a race with the recovery sweep collapse to a no-op (affected rows = 0 → {@code IGNORED}).
 *
 * <p>On exhaustion the job is marked {@code FAILED} and an operator-facing dead-letter row is
 * written in the same transaction. No framework dependencies; wired in from {@code config}.
 */
public class HandleJobResultService implements HandleJobResultUseCase {

    private static final Logger log = LoggerFactory.getLogger(HandleJobResultService.class);

    private final JobRepository jobRepository;
    private final DeadLetterRepository deadLetterRepository;
    private final RetryPolicy retryPolicy;
    private final TransactionRunner transactionRunner;

    public HandleJobResultService(JobRepository jobRepository,
                                  DeadLetterRepository deadLetterRepository,
                                  RetryPolicy retryPolicy,
                                  TransactionRunner transactionRunner) {
        this.jobRepository = jobRepository;
        this.deadLetterRepository = deadLetterRepository;
        this.retryPolicy = retryPolicy;
        this.transactionRunner = transactionRunner;
    }

    @Override
    public Disposition handle(JobResultCommand command) {
        return transactionRunner.execute(() -> {
            Optional<Job> maybeJob = jobRepository.findById(command.jobId());
            if (maybeJob.isEmpty()) {
                log.info("event=result_ignored reason=unknown_job jobId={} occurrenceId={}",
                        command.jobId(), command.occurrenceId());
                return Disposition.IGNORED;
            }

            Job job = maybeJob.get();
            if (job.getStatus() != JobStatus.IN_FLIGHT) {
                log.info("event=result_ignored reason=not_in_flight jobId={} status={} occurrenceId={}",
                        job.getId(), job.getStatus(), command.occurrenceId());
                return Disposition.IGNORED;
            }

            if (command.outcome() == ExecutionOutcome.SUCCEEDED) {
                return applySuccess(job, command);
            }
            return applyFailure(job, command);
        });
    }

    private Disposition applySuccess(Job job, JobResultCommand command) {
        if (jobRepository.markCompleted(job.getId()) == 0) {
            return ignoredConcurrent(job, command);
        }
        log.info("event=result_completed jobId={} occurrenceId={}", job.getId(), command.occurrenceId());
        return Disposition.COMPLETED;
    }

    private Disposition applyFailure(Job job, JobResultCommand command) {
        if (retryPolicy.isExhausted(job.getExecutionAttempts(), job.getMaxAttempts())) {
            if (jobRepository.failPermanently(job.getId(), command.error()) == 0) {
                return ignoredConcurrent(job, command);
            }
            deadLetterRepository.save(DeadLetter.forExhaustedJob(
                    job.getId(), job.getPayload(), command.error(), Instant.now()));
            log.warn("event=result_dead_lettered jobId={} executionAttempts={} maxAttempts={} occurrenceId={}",
                    job.getId(), job.getExecutionAttempts() + 1, job.getMaxAttempts(), command.occurrenceId());
            return Disposition.FAILED_EXHAUSTED;
        }

        Instant nextRunAt = retryPolicy.nextRunAt(
                Instant.now(), job.getExecutionAttempts(), job.getBackoffBaseMs(), job.getBackoffMaxMs());
        if (jobRepository.rescheduleForRetry(job.getId(), nextRunAt, command.error()) == 0) {
            return ignoredConcurrent(job, command);
        }
        log.info("event=result_retry_scheduled jobId={} nextAttempt={} nextRunAt={} occurrenceId={}",
                job.getId(), job.getExecutionAttempts() + 1, nextRunAt, command.occurrenceId());
        return Disposition.RETRY_SCHEDULED;
    }

    private Disposition ignoredConcurrent(Job job, JobResultCommand command) {
        log.info("event=result_ignored reason=concurrent_transition jobId={} occurrenceId={}",
                job.getId(), command.occurrenceId());
        return Disposition.IGNORED;
    }
}
