package com.aghlmand.job_scheduler.application.usecase;

import com.aghlmand.job_scheduler.application.port.out.JobPublisher;
import com.aghlmand.job_scheduler.application.port.out.JobPublisher.PublishResult;
import com.aghlmand.job_scheduler.application.port.out.OutboxRepository;
import com.aghlmand.job_scheduler.application.port.out.TransactionRunner;
import com.aghlmand.job_scheduler.domain.model.OutboxMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link RelayOutboxService} — the at-least-once dispatch partitioning. Verifies
 * the seam rule: broker-confirmed rows are deleted, failed rows have their publish-attempt counter
 * bumped (parking past the cap), a mixed batch routes each id to the right side, and an empty claim
 * neither publishes nor writes.
 */
class RelayOutboxServiceTest {

    private static final int BATCH_SIZE = 10;
    private static final int MAX_PUBLISH_ATTEMPTS = 3;

    private OutboxRepository outboxRepository;
    private JobPublisher jobPublisher;
    private RelayOutboxService service;

    @BeforeEach
    void setUp() {
        outboxRepository = mock(OutboxRepository.class);
        jobPublisher = mock(JobPublisher.class);
        TransactionRunner runner = new TransactionRunner() {
            @Override public <T> T execute(Supplier<T> work) {
                return work.get();
            }
        };
        service = new RelayOutboxService(outboxRepository, jobPublisher, runner, BATCH_SIZE, MAX_PUBLISH_ATTEMPTS);
    }

    private static OutboxMessage existing(UUID id) {
        Instant t = Instant.parse("2026-06-11T00:00:00Z");
        return OutboxMessage.existing(id, UUID.randomUUID(), UUID.randomUUID(),
                "email.send", "{}", t, 0);
    }

    @Test
    void emptyBatchNeitherPublishesNorWrites() {
        when(outboxRepository.claimUnsent(BATCH_SIZE)).thenReturn(List.of());

        assertThat(service.relayOnce()).isZero();
        verify(jobPublisher, never()).publish(anyList());
        verify(outboxRepository, never()).deleteByIds(anyList());
        verify(outboxRepository, never()).recordPublishFailures(anyList(), anyInt());
    }

    @Test
    void confirmedRowsAreDeleted() {
        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();
        List<OutboxMessage> batch = List.of(existing(id1), existing(id2));
        when(outboxRepository.claimUnsent(BATCH_SIZE)).thenReturn(batch);
        when(jobPublisher.publish(batch)).thenReturn(new PublishResult(List.of(id1, id2), List.of()));

        assertThat(service.relayOnce()).isEqualTo(2);
        verify(outboxRepository).deleteByIds(List.of(id1, id2));
        verify(outboxRepository, never()).recordPublishFailures(anyList(), anyInt());
    }

    @Test
    void failedRowsHavePublishFailuresRecorded() {
        UUID id1 = UUID.randomUUID();
        List<OutboxMessage> batch = List.of(existing(id1));
        when(outboxRepository.claimUnsent(BATCH_SIZE)).thenReturn(batch);
        when(jobPublisher.publish(batch)).thenReturn(new PublishResult(List.of(), List.of(id1)));

        assertThat(service.relayOnce()).isEqualTo(1);
        verify(outboxRepository).recordPublishFailures(List.of(id1), MAX_PUBLISH_ATTEMPTS);
        verify(outboxRepository, never()).deleteByIds(anyList());
    }

    @Test
    void mixedBatchRoutesEachIdToTheCorrectSide() {
        UUID confirmed = UUID.randomUUID();
        UUID failed = UUID.randomUUID();
        List<OutboxMessage> batch = List.of(existing(confirmed), existing(failed));
        when(outboxRepository.claimUnsent(BATCH_SIZE)).thenReturn(batch);
        when(jobPublisher.publish(batch))
                .thenReturn(new PublishResult(List.of(confirmed), List.of(failed)));

        assertThat(service.relayOnce()).isEqualTo(2);
        verify(outboxRepository).deleteByIds(List.of(confirmed));
        verify(outboxRepository).recordPublishFailures(List.of(failed), MAX_PUBLISH_ATTEMPTS);
    }
}
