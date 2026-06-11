package com.aghlmand.job_scheduler.adapter.out.messaging;

import com.aghlmand.job_scheduler.application.port.out.JobPublisher;
import com.aghlmand.job_scheduler.domain.model.OutboxMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.connection.CorrelationData.Confirm;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * RabbitMQ implementation of {@link JobPublisher}. Publishes each outbox message to the topic
 * exchange (routing key = {@code jobType}) as a persistent JSON message, then waits for the
 * broker's publisher confirm. The {@link CorrelationData} id is the outbox-row id, so each
 * confirm is matched back to the row it acknowledges.
 *
 * <p>A row is reported confirmedIds only on an ACK; a nack, a confirm timeout, or a send error is
 * reported failedIds. This is the seam that makes "delete only on confirm" — and therefore
 * at-least-once delivery — hold.
 */
@Component
public class RabbitJobPublisher implements JobPublisher {

    private static final Logger log = LoggerFactory.getLogger(RabbitJobPublisher.class);

    private final RabbitTemplate rabbitTemplate;
    private final ObjectMapper objectMapper;
    private final String exchange;
    private final long confirmTimeoutMs;

    public RabbitJobPublisher(RabbitTemplate rabbitTemplate,
                              ObjectMapper objectMapper,
                              @Value("${scheduler.relay.exchange}") String exchange,
                              @Value("${scheduler.relay.confirm-timeout-ms}") long confirmTimeoutMs) {
        this.rabbitTemplate = rabbitTemplate;
        this.objectMapper = objectMapper;
        this.exchange = exchange;
        this.confirmTimeoutMs = confirmTimeoutMs;
    }

    @Override
    public PublishResult publish(List<OutboxMessage> messages) {
        List<UUID> confirmed = new ArrayList<>();
        List<UUID> failed = new ArrayList<>();
        Map<UUID, CompletableFuture<Confirm>> pending = new LinkedHashMap<>();

        // Fire all sends first, then await confirms — so the wait is bounded by the timeout,
        // not the timeout times the batch size.
        for (OutboxMessage message : messages) {
            UUID outboxId = message.getId();
            try {
                CorrelationData correlation = new CorrelationData(outboxId.toString());
                rabbitTemplate.send(exchange, message.getJobType(), toAmqpMessage(message), correlation);
                pending.put(outboxId, correlation.getFuture());
            } catch (Exception e) {
                // Couldn't even hand the message to the template (serialization / channel error).
                log.warn("event=publish_send_error outboxId={} jobType={} error={}",
                        outboxId, message.getJobType(), e.toString());
                failed.add(outboxId);
            }
        }

        for (Map.Entry<UUID, CompletableFuture<Confirm>> entry : pending.entrySet()) {
            UUID outboxId = entry.getKey();
            try {
                Confirm confirm = entry.getValue().get(confirmTimeoutMs, TimeUnit.MILLISECONDS);
                if (confirm != null && confirm.ack()) {
                    confirmed.add(outboxId);
                } else {
                    log.warn("event=publish_nack outboxId={} reason={}",
                            outboxId, confirm != null ? confirm.reason() : "null-confirm");
                    failed.add(outboxId);
                }
            } catch (Exception e) {
                // Timeout / interruption — treat as unconfirmed; the row stays NEW and is retried.
                log.warn("event=publish_confirm_timeout outboxId={} error={}", outboxId, e.toString());
                failed.add(outboxId);
            }
        }

        return new PublishResult(confirmed, failed);
    }

    /** Build the forward message contract, embedding the opaque payload as raw JSON. */
    private Message toAmqpMessage(OutboxMessage message) throws Exception {
        ObjectNode root = objectMapper.createObjectNode();
        root.put("occurrenceId", message.getOccurrenceId().toString());
        root.put("jobId", message.getJobId().toString());
        root.put("jobType", message.getJobType());
        root.set("payload", objectMapper.readTree(message.getPayload()));
        root.put("scheduledTime", message.getScheduledTime().toString());

        byte[] body = objectMapper.writeValueAsBytes(root);

        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setContentEncoding(StandardCharsets.UTF_8.name());
        props.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        props.setMessageId(message.getOccurrenceId().toString());
        return new Message(body, props);
    }
}
