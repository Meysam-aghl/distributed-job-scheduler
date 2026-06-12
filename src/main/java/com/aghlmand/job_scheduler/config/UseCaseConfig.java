package com.aghlmand.job_scheduler.config;

import com.aghlmand.job_scheduler.application.port.in.CreateJobUseCase;
import com.aghlmand.job_scheduler.application.port.in.HandleJobResultUseCase;
import com.aghlmand.job_scheduler.application.port.in.PollAndDispatchUseCase;
import com.aghlmand.job_scheduler.application.port.in.RelayOutboxUseCase;
import com.aghlmand.job_scheduler.application.port.out.DeadLetterRepository;
import com.aghlmand.job_scheduler.application.port.out.JobPublisher;
import com.aghlmand.job_scheduler.application.port.out.JobRepository;
import com.aghlmand.job_scheduler.application.port.out.OutboxRepository;
import com.aghlmand.job_scheduler.application.port.out.TransactionRunner;
import com.aghlmand.job_scheduler.application.usecase.CreateJobService;
import com.aghlmand.job_scheduler.application.usecase.HandleJobResultService;
import com.aghlmand.job_scheduler.application.usecase.PollAndDispatchService;
import com.aghlmand.job_scheduler.application.usecase.RelayOutboxService;
import com.aghlmand.job_scheduler.domain.service.RetryPolicy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Random;

/**
 * Wires framework-free application use cases into the Spring context, keeping the
 * {@code application} layer free of Spring annotations.
 */
@Configuration
public class UseCaseConfig {

    @Bean
    CreateJobUseCase createJobUseCase(JobRepository jobRepository) {
        return new CreateJobService(jobRepository);
    }

    @Bean
    PollAndDispatchUseCase pollAndDispatchUseCase(
            JobRepository jobRepository,
            OutboxRepository outboxRepository,
            TransactionRunner transactionRunner,
            @Value("${scheduler.poller.batch-size:100}") int batchSize,
            @Value("${scheduler.poller.lease-ms:300000}") long leaseMillis) {
        return new PollAndDispatchService(
                jobRepository, outboxRepository, transactionRunner, batchSize, leaseMillis);
    }

    @Bean
    RelayOutboxUseCase relayOutboxUseCase(
            OutboxRepository outboxRepository,
            JobPublisher jobPublisher,
            TransactionRunner transactionRunner,
            @Value("${scheduler.relay.batch-size:100}") int batchSize,
            @Value("${scheduler.relay.max-publish-attempts:10}") int maxPublishAttempts) {
        return new RelayOutboxService(
                outboxRepository, jobPublisher, transactionRunner, batchSize, maxPublishAttempts);
    }

    /** Pure domain backoff/exhaustion rules; {@link Random} (thread-safe) supplies jitter. */
    @Bean
    RetryPolicy retryPolicy() {
        return new RetryPolicy(new Random());
    }

    @Bean
    HandleJobResultUseCase handleJobResultUseCase(JobRepository jobRepository,
                                                  DeadLetterRepository deadLetterRepository,
                                                  RetryPolicy retryPolicy,
                                                  TransactionRunner transactionRunner) {
        return new HandleJobResultService(
                jobRepository, deadLetterRepository, retryPolicy, transactionRunner);
    }
}
