package com.aghlmand.job_scheduler.application.usecase;

import com.aghlmand.job_scheduler.application.port.in.ExecutionOutcome;
import com.aghlmand.job_scheduler.application.port.in.HandleJobResultUseCase.Disposition;
import com.aghlmand.job_scheduler.application.port.in.JobResultCommand;
import com.aghlmand.job_scheduler.application.port.out.DeadLetterRepository;
import com.aghlmand.job_scheduler.application.port.out.JobRepository;
import com.aghlmand.job_scheduler.application.port.out.TransactionRunner;
import com.aghlmand.job_scheduler.domain.model.DeadLetter;
import com.aghlmand.job_scheduler.domain.model.Job;
import com.aghlmand.job_scheduler.domain.model.JobStatus;
import com.aghlmand.job_scheduler.domain.service.RetryPolicy;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link HandleJobResultService} — the result-feedback brain. Covers the full
 * decision matrix: success vs. failure, retry-left vs. exhausted, and the idempotency guards
 * (unknown job, not-IN_FLIGHT, and the guarded-update-returns-0 concurrent transition) that make
 * duplicate results and a recovery-sweep race collapse to {@code IGNORED}.
 */
class HandleJobResultServiceTest {

    private static final UUID JOB_ID = UUID.fromString("00000000-0000-0000-0000-000000000001");
    private static final UUID OCCURRENCE_ID = UUID.fromString("00000000-0000-0000-0000-0000000000ff");

    private JobRepository jobRepository;
    private DeadLetterRepository deadLetterRepository;
    private HandleJobResultService service;

    @BeforeEach
    void setUp() {
        jobRepository = mock(JobRepository.class);
        deadLetterRepository = mock(DeadLetterRepository.class);
        // Zero-jitter RetryPolicy so retry timing is deterministic, plus a pass-through runner.
        RetryPolicy retryPolicy = new RetryPolicy(new RandomGenerator() {
            @Override public long nextLong()    { return 0L; }
            @Override public double nextDouble() { return 0.0; }
        });
        service = new HandleJobResultService(
                jobRepository, deadLetterRepository, retryPolicy, passThroughRunner());
    }

    /** Runs the supplied work immediately, mirroring a committed transaction. */
    private static TransactionRunner passThroughRunner() {
        return new TransactionRunner() {
            @Override public <T> T execute(Supplier<T> work) {
                return work.get();
            }
        };
    }

    private static Job inFlightJob(int executionAttempts, int maxAttempts) {
        Instant t = Instant.parse("2026-06-11T00:00:00Z");
        return Job.rehydrate(JOB_ID, "name", "email.send", "{}",
                JobStatus.IN_FLIGHT, t, t,
                executionAttempts, maxAttempts, 1000L, null, t, t);
    }

    private static JobResultCommand success() {
        return new JobResultCommand(OCCURRENCE_ID, JOB_ID, ExecutionOutcome.SUCCEEDED, null);
    }

    private static JobResultCommand failure() {
        return new JobResultCommand(OCCURRENCE_ID, JOB_ID, ExecutionOutcome.FAILED, "boom");
    }

    @Test
    void successOnInFlightJobMarksCompleted() {
        when(jobRepository.findById(JOB_ID)).thenReturn(Optional.of(inFlightJob(0, 5)));
        when(jobRepository.markCompleted(JOB_ID)).thenReturn(1);

        assertThat(service.handle(success())).isEqualTo(Disposition.COMPLETED);
        verify(jobRepository).markCompleted(JOB_ID);
    }

    @Test
    void failureWithRetriesLeftReschedulesForRetry() {
        when(jobRepository.findById(JOB_ID)).thenReturn(Optional.of(inFlightJob(0, 5)));
        when(jobRepository.rescheduleForRetry(eq(JOB_ID), any(Instant.class), eq("boom"))).thenReturn(1);

        assertThat(service.handle(failure())).isEqualTo(Disposition.RETRY_SCHEDULED);
        verify(jobRepository).rescheduleForRetry(eq(JOB_ID), any(Instant.class), eq("boom"));
        verify(jobRepository, never()).failPermanently(any(), any());
        verify(deadLetterRepository, never()).save(any());
    }

    @Test
    void failureOnLastAttemptFailsPermanently() {
        // attempts=4, max=5 -> this failure is the 5th and exhausts the budget.
        when(jobRepository.findById(JOB_ID)).thenReturn(Optional.of(inFlightJob(4, 5)));
        when(jobRepository.failPermanently(JOB_ID, "boom")).thenReturn(1);

        assertThat(service.handle(failure())).isEqualTo(Disposition.FAILED_EXHAUSTED);
        verify(jobRepository).failPermanently(JOB_ID, "boom");
        verify(jobRepository, never()).rescheduleForRetry(any(), any(), any());
        verify(deadLetterRepository).save(any(DeadLetter.class));
    }

    @Test
    void exhaustionWritesDeadLetterWithJobDetails() {
        when(jobRepository.findById(JOB_ID)).thenReturn(Optional.of(inFlightJob(4, 5)));
        when(jobRepository.failPermanently(JOB_ID, "boom")).thenReturn(1);

        service.handle(failure());

        ArgumentCaptor<DeadLetter> captor = ArgumentCaptor.forClass(DeadLetter.class);
        verify(deadLetterRepository).save(captor.capture());
        DeadLetter saved = captor.getValue();
        assertThat(saved.getJobId()).isEqualTo(JOB_ID);
        assertThat(saved.getPayload()).isEqualTo("{}");
        assertThat(saved.getFinalError()).isEqualTo("boom");
        assertThat(saved.getLastAttemptAt()).isNotNull();
    }

    @Test
    void unknownJobIsIgnored() {
        when(jobRepository.findById(JOB_ID)).thenReturn(Optional.empty());

        assertThat(service.handle(success())).isEqualTo(Disposition.IGNORED);
        verify(jobRepository, never()).markCompleted(any());
    }

    @Test
    void resultForJobNotInFlightIsIgnored() {
        Instant t = Instant.parse("2026-06-11T00:00:00Z");
        Job completed = Job.rehydrate(JOB_ID, "name", "email.send", "{}",
                JobStatus.COMPLETED, t, t, 1, 5, 1000L, null, t, t);
        when(jobRepository.findById(JOB_ID)).thenReturn(Optional.of(completed));

        assertThat(service.handle(success())).isEqualTo(Disposition.IGNORED);
        verify(jobRepository, never()).markCompleted(any());
    }

    @Test
    void concurrentTransitionOnSuccessIsIgnored() {
        // Loaded as IN_FLIGHT, but the guarded update finds 0 rows -> someone else moved it.
        when(jobRepository.findById(JOB_ID)).thenReturn(Optional.of(inFlightJob(0, 5)));
        when(jobRepository.markCompleted(JOB_ID)).thenReturn(0);

        assertThat(service.handle(success())).isEqualTo(Disposition.IGNORED);
    }

    @Test
    void concurrentTransitionOnRetryIsIgnored() {
        when(jobRepository.findById(JOB_ID)).thenReturn(Optional.of(inFlightJob(0, 5)));
        when(jobRepository.rescheduleForRetry(eq(JOB_ID), any(Instant.class), eq("boom"))).thenReturn(0);

        assertThat(service.handle(failure())).isEqualTo(Disposition.IGNORED);
    }

    @Test
    void concurrentTransitionOnExhaustionIsIgnored() {
        when(jobRepository.findById(JOB_ID)).thenReturn(Optional.of(inFlightJob(4, 5)));
        when(jobRepository.failPermanently(JOB_ID, "boom")).thenReturn(0);

        assertThat(service.handle(failure())).isEqualTo(Disposition.IGNORED);
        // The guarded update lost the race, so no dead-letter row must be written.
        verify(deadLetterRepository, never()).save(any());
    }
}
