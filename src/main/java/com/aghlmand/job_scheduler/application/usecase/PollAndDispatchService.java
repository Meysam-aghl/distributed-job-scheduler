package com.aghlmand.job_scheduler.application.usecase;

import com.aghlmand.job_scheduler.application.port.in.PollAndDispatchUseCase;
import com.aghlmand.job_scheduler.application.port.out.JobRepository;
import com.aghlmand.job_scheduler.application.port.out.OutboxRepository;
import com.aghlmand.job_scheduler.application.port.out.TransactionRunner;
import com.aghlmand.job_scheduler.domain.model.Job;
import com.aghlmand.job_scheduler.domain.model.OutboxMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Interactor for {@link PollAndDispatchUseCase}. Claims a batch of due jobs and writes their
 * outbox entries in a single transaction (via {@link TransactionRunner}) — so the
 * {@code ACTIVE → IN_FLIGHT} transition and the outbox insert commit together, closing the
 * dual-write gap. No framework dependencies; wired into Spring from the {@code config} package.
 */
public class PollAndDispatchService implements PollAndDispatchUseCase {

    private static final Logger log = LoggerFactory.getLogger(PollAndDispatchService.class);

    private final JobRepository jobRepository;
    private final OutboxRepository outboxRepository;
    private final TransactionRunner transactionRunner;
    private final int batchSize;
    private final long leaseMillis;

    public PollAndDispatchService(JobRepository jobRepository,
                                  OutboxRepository outboxRepository,
                                  TransactionRunner transactionRunner,
                                  int batchSize,
                                  long leaseMillis) {
        this.jobRepository = jobRepository;
        this.outboxRepository = outboxRepository;
        this.transactionRunner = transactionRunner;
        this.batchSize = batchSize;
        this.leaseMillis = leaseMillis;
    }

    @Override
    public int pollAndDispatch() {
        return transactionRunner.execute(() -> {
            List<Job> claimed = jobRepository.claimDueJobs(batchSize, leaseMillis);
            if (claimed.isEmpty()) {
                return 0;
            }

            List<OutboxMessage> messages = claimed.stream()
                    .map(OutboxMessage::forClaimedJob)
                    .toList();
            outboxRepository.saveAll(messages);

            for (OutboxMessage message : messages) {
                log.info("event=job_claimed jobId={} jobType={} occurrenceId={} scheduledTime={}",
                        message.getJobId(), message.getJobType(),
                        message.getOccurrenceId(), message.getScheduledTime());
            }
            return claimed.size();
        });
    }
}
