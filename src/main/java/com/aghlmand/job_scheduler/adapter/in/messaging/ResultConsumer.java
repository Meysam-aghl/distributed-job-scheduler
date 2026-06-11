package com.aghlmand.job_scheduler.adapter.in.messaging;

import com.aghlmand.job_scheduler.adapter.in.messaging.dto.JobResultMessage;
import com.aghlmand.job_scheduler.application.port.in.ExecutionOutcome;
import com.aghlmand.job_scheduler.application.port.in.HandleJobResultUseCase;
import com.aghlmand.job_scheduler.application.port.in.JobResultCommand;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.UUID;

/**
 * Result Consumer — inbound adapter that listens on {@code jobs.results} and drives the
 * {@link HandleJobResultUseCase}. Belongs to the {@code consumer} runtime role; gated by
 * {@code scheduler.consumer.enabled} (default on). See docs/architecture.md §11.
 *
 * <p>Parses the wire message itself (consistent with the publisher adapter). Poison messages
 * (unparseable / invalid) are logged and discarded so they don't requeue forever; transient
 * failures inside the use case propagate so the broker redelivers.
 */
@Component
@ConditionalOnProperty(name = "scheduler.consumer.enabled", matchIfMissing = true)
public class ResultConsumer {

    private static final Logger log = LoggerFactory.getLogger(ResultConsumer.class);

    private final HandleJobResultUseCase handleJobResult;
    private final ObjectMapper objectMapper;

    public ResultConsumer(HandleJobResultUseCase handleJobResult, ObjectMapper objectMapper) {
        this.handleJobResult = handleJobResult;
        this.objectMapper = objectMapper;
    }

    @RabbitListener(queues = "${scheduler.consumer.queue}")
    public void onResult(byte[] body) {
        JobResultCommand command;
        try {
            JobResultMessage message = objectMapper.readValue(body, JobResultMessage.class);
            command = toCommand(message);
        } catch (Exception e) {
            // Malformed / invalid: discarding (ack) is correct — requeueing would loop forever.
            log.error("event=result_rejected reason=unprocessable error={}", e.toString());
            return;
        }
        // Transient failures (DB/broker) propagate from here so the message is redelivered.
        handleJobResult.handle(command);
    }

    private JobResultCommand toCommand(JobResultMessage message) {
        UUID jobId = UUID.fromString(requireText(message.jobId(), "jobId"));
        UUID occurrenceId = UUID.fromString(requireText(message.occurrenceId(), "occurrenceId"));
        ExecutionOutcome outcome = ExecutionOutcome.valueOf(
                requireText(message.outcome(), "outcome").toUpperCase(Locale.ROOT));
        return new JobResultCommand(occurrenceId, jobId, outcome, message.error());
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        return value;
    }
}
