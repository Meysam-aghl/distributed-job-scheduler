package com.aghlmand.job_scheduler.adapter.in.messaging;

import com.aghlmand.job_scheduler.application.port.out.JobRepository;
import com.aghlmand.job_scheduler.domain.model.Job;
import com.aghlmand.job_scheduler.domain.model.JobStatus;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.RabbitMQContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end test of the Result Consumer's RabbitMQ wiring against real RabbitMQ + PostgreSQL
 * containers: the parts no unit test can reach — message delivery, deserialization into a
 * {@code JobResultCommand}, the job transition it drives, and the poison-message path that
 * rejects-without-requeue so the broker dead-letters to {@code jobs.results.dlq}.
 *
 * <p>The {@code consumer} role is enabled here (and the scheduler drivers disabled) so only the
 * listener and its topology are active.
 */
@SpringBootTest(properties = {
        "scheduler.poller.enabled=false",
        "scheduler.relay.enabled=false",
        "scheduler.recovery.enabled=false",
        "scheduler.consumer.enabled=true"
})
@Import(ResultConsumerRabbitIntegrationTest.Containers.class)
class ResultConsumerRabbitIntegrationTest {

    @TestConfiguration(proxyBeanMethods = false)
    static class Containers {

        @Bean
        @ServiceConnection
        @SuppressWarnings("resource")
        PostgreSQLContainer<?> postgres() {
            return new PostgreSQLContainer<>("postgres:16-alpine");
        }

        @Bean
        @ServiceConnection
        @SuppressWarnings("resource")
        RabbitMQContainer rabbitmq() {
            return new RabbitMQContainer("rabbitmq:4");
        }
    }

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private JobRepository jobRepository;

    @Value("${scheduler.consumer.queue}")
    private String resultsQueue;

    @Value("${scheduler.consumer.dlq}")
    private String dlq;

    @Test
    void successfulResultDrivesTheJobToCompleted() {
        UUID jobId = seedInFlightJob();

        publishToResults("""
                {"occurrenceId":"%s","jobId":"%s","outcome":"SUCCEEDED"}
                """.formatted(UUID.randomUUID(), jobId));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(jobRepository.findById(jobId).orElseThrow().getStatus())
                        .isEqualTo(JobStatus.COMPLETED));
    }

    @Test
    void malformedResultIsRejectedToTheDeadLetterQueue() {
        publishToResults("this is not json");

        // Reject-without-requeue dead-letters it to jobs.results.dlq for operator inspection.
        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(rabbitTemplate.receive(dlq)).isNotNull());
    }

    /** Send exact bytes via the default exchange (routing key = queue name), bypassing any
     *  message converter so the consumer receives precisely what a worker would publish. */
    private void publishToResults(String json) {
        Message message = MessageBuilder
                .withBody(json.getBytes(StandardCharsets.UTF_8))
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .build();
        rabbitTemplate.send(resultsQueue, message);
    }

    private UUID seedInFlightJob() {
        Instant now = Instant.now();
        Job job = Job.rehydrate(UUID.randomUUID(), "name", "email.send", "{}",
                JobStatus.IN_FLIGHT, now, now, 0, 5, 1000L, null, now, now);
        return jobRepository.save(job).getId();
    }
}
