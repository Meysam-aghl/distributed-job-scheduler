package com.aghlmand.job_scheduler.application.usecase;

import com.aghlmand.job_scheduler.application.port.in.RelayOutboxUseCase;
import com.aghlmand.job_scheduler.application.port.out.JobPublisher;
import com.aghlmand.job_scheduler.application.port.out.JobPublisher.PublishResult;
import com.aghlmand.job_scheduler.application.port.out.OutboxRepository;
import com.aghlmand.job_scheduler.application.port.out.TransactionRunner;
import com.aghlmand.job_scheduler.domain.model.OutboxMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Interactor for {@link RelayOutboxUseCase}. One tick = one transaction:
 *
 * <ol>
 *   <li>claim a batch of {@code NEW} outbox rows ({@code FOR UPDATE SKIP LOCKED});</li>
 *   <li>publish them and wait for broker confirms;</li>
 *   <li>{@code DELETE} the confirmedIds rows and bump {@code publish_attempts} on the failedIds
 *       ones (parking those past the cap).</li>
 * </ol>
 *
 * <p>The claim lock is held across the publish (the whole tick is one transaction), so if the
 * relay crashes before commit the rows roll back to {@code NEW} and are retried — delivery is
 * at-least-once. The reverse seam (broker ACKs, then the commit is lost) re-publishes a row a
 * worker already saw; workers dedupe on {@code occurrenceId}. No framework dependencies; wired
 * into Spring from the {@code config} package.
 */
public class RelayOutboxService implements RelayOutboxUseCase {

    private static final Logger log = LoggerFactory.getLogger(RelayOutboxService.class);

    private final OutboxRepository outboxRepository;
    private final JobPublisher jobPublisher;
    private final TransactionRunner transactionRunner;
    private final int batchSize;
    private final int maxPublishAttempts;

    public RelayOutboxService(OutboxRepository outboxRepository,
                              JobPublisher jobPublisher,
                              TransactionRunner transactionRunner,
                              int batchSize,
                              int maxPublishAttempts) {
        this.outboxRepository = outboxRepository;
        this.jobPublisher = jobPublisher;
        this.transactionRunner = transactionRunner;
        this.batchSize = batchSize;
        this.maxPublishAttempts = maxPublishAttempts;
    }

    @Override
    public int relayOnce() {
        return transactionRunner.execute(() -> {
            List<OutboxMessage> batch = outboxRepository.claimUnsent(batchSize);
            if (batch.isEmpty()) {
                return 0;
            }

            PublishResult result = jobPublisher.publish(batch);

            if (!result.confirmedIds().isEmpty()) {
                outboxRepository.deleteByIds(result.confirmedIds());
            }
            if (!result.failedIds().isEmpty()) {
                outboxRepository.recordPublishFailures(result.failedIds(), maxPublishAttempts);
            }

            for (OutboxMessage message : batch) {
                boolean ok = result.confirmedIds().contains(message.getId());
                if (ok) {
                    log.info("event=dispatched outboxId={} jobId={} jobType={} occurrenceId={}",
                            message.getId(), message.getJobId(), message.getJobType(),
                            message.getOccurrenceId());
                } else {
                    int attempts = message.getPublishAttempts() + 1;
                    boolean parked = attempts >= maxPublishAttempts;
                    log.warn("event=dispatch_failed outboxId={} jobId={} jobType={} publishAttempts={} parked={}",
                            message.getId(), message.getJobId(), message.getJobType(), attempts, parked);
                }
            }
            return batch.size();
        });
    }
}
