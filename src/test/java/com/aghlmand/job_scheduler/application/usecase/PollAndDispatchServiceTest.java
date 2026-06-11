package com.aghlmand.job_scheduler.application.usecase;

import com.aghlmand.job_scheduler.application.port.out.JobRepository;
import com.aghlmand.job_scheduler.application.port.out.OutboxRepository;
import com.aghlmand.job_scheduler.application.port.out.TransactionRunner;
import com.aghlmand.job_scheduler.domain.model.Job;
import com.aghlmand.job_scheduler.domain.model.JobStatus;
import com.aghlmand.job_scheduler.domain.model.OutboxMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link PollAndDispatchService} — the transactional-outbox claim path. Verifies
 * that claiming N due jobs writes exactly N outbox entries (one per job, correctly derived) within
 * a single transaction, and that an empty claim touches the outbox not at all.
 */
class PollAndDispatchServiceTest {

    private static final int BATCH_SIZE = 10;
    private static final long LEASE_MS = 30_000L;

    private JobRepository jobRepository;
    private OutboxRepository outboxRepository;
    private PollAndDispatchService service;

    @BeforeEach
    void setUp() {
        jobRepository = mock(JobRepository.class);
        outboxRepository = mock(OutboxRepository.class);
        TransactionRunner runner = new TransactionRunner() {
            @Override public <T> T execute(Supplier<T> work) {
                return work.get();
            }
        };
        service = new PollAndDispatchService(jobRepository, outboxRepository, runner, BATCH_SIZE, LEASE_MS);
    }

    private static Job claimedJob(String suffix) {
        Instant t = Instant.parse("2026-06-11T00:00:00Z");
        return Job.rehydrate(UUID.fromString("00000000-0000-0000-0000-0000000000" + suffix),
                "name", "email.send", "{}",
                JobStatus.IN_FLIGHT, t, t, 0, 5, 1000L, null, t, t);
    }

    @Test
    void noDueJobsWritesNothingToOutbox() {
        when(jobRepository.claimDueJobs(BATCH_SIZE, LEASE_MS)).thenReturn(List.of());

        assertThat(service.pollAndDispatch()).isZero();
        verify(outboxRepository, never()).saveAll(org.mockito.ArgumentMatchers.anyList());
    }

    @Test
    void claimedJobsProduceOneOutboxEntryEach() {
        Job a = claimedJob("aa");
        Job b = claimedJob("bb");
        when(jobRepository.claimDueJobs(BATCH_SIZE, LEASE_MS)).thenReturn(List.of(a, b));

        int dispatched = service.pollAndDispatch();

        assertThat(dispatched).isEqualTo(2);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<OutboxMessage>> captor = ArgumentCaptor.forClass(List.class);
        verify(outboxRepository).saveAll(captor.capture());

        List<OutboxMessage> saved = captor.getValue();
        assertThat(saved).hasSize(2);
        assertThat(saved).extracting(OutboxMessage::getJobId)
                .containsExactly(a.getId(), b.getId());
        // Each entry is derived from its claimed job: same occurrenceId the domain would mint.
        assertThat(saved.get(0).getOccurrenceId())
                .isEqualTo(OutboxMessage.forClaimedJob(a).getOccurrenceId());
        assertThat(saved).allSatisfy(m -> assertThat(m.getPublishAttempts()).isZero());
    }

    @Test
    void claimUsesConfiguredBatchSizeAndLease() {
        when(jobRepository.claimDueJobs(anyInt(), anyLong())).thenReturn(List.of());

        service.pollAndDispatch();

        verify(jobRepository).claimDueJobs(BATCH_SIZE, LEASE_MS);
    }
}
