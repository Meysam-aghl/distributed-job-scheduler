package com.aghlmand.job_scheduler.adapter.out.messaging;

import com.aghlmand.job_scheduler.domain.model.OutboxMessage;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Verifies the JSON wire contract the relay publishes after the Jackson 3 migration: the body must
 * carry the occurrence/job identity, the routing key, the logical fire time, and the opaque payload
 * embedded as a nested JSON object (not a re-escaped string). Confirms are not driven here — the
 * publish simply times out unconfirmed, which is irrelevant to the serialized message under test.
 */
class RabbitJobPublisherTest {

    private static final JsonMapper MAPPER = JsonMapper.builder().build();

    @Test
    void publishesPayloadAsNestedJsonWithExpectedEnvelope() {
        RabbitTemplate rabbitTemplate = mock(RabbitTemplate.class);
        // Tiny confirm timeout: with a mocked template no confirm ever arrives, and we only care
        // about what was handed to send().
        RabbitJobPublisher publisher = new RabbitJobPublisher(rabbitTemplate, MAPPER, "jobs.exchange", 1L);

        UUID occurrenceId = UUID.fromString("00000000-0000-0000-0000-0000000000aa");
        UUID jobId = UUID.fromString("00000000-0000-0000-0000-0000000000bb");
        Instant scheduledTime = Instant.parse("2026-06-11T00:00:00Z");
        OutboxMessage message = OutboxMessage.existing(
                UUID.randomUUID(), jobId, occurrenceId, "email.send",
                "{\"to\":\"a@b.com\"}", scheduledTime, 0);

        publisher.publish(List.of(message));

        ArgumentCaptor<Message> sent = ArgumentCaptor.forClass(Message.class);
        verify(rabbitTemplate).send(eq("jobs.exchange"), eq("email.send"), sent.capture(),
                any(CorrelationData.class));

        Message amqp = sent.getValue();
        MessageProperties props = amqp.getMessageProperties();
        assertThat(props.getContentType()).isEqualTo(MessageProperties.CONTENT_TYPE_JSON);
        assertThat(props.getDeliveryMode()).isEqualTo(MessageDeliveryMode.PERSISTENT);
        assertThat(props.getMessageId()).isEqualTo(occurrenceId.toString());

        JsonNode body = MAPPER.readTree(amqp.getBody());
        JsonNode expected = MAPPER.readTree("""
                {
                  "occurrenceId": "00000000-0000-0000-0000-0000000000aa",
                  "jobId": "00000000-0000-0000-0000-0000000000bb",
                  "jobType": "email.send",
                  "payload": { "to": "a@b.com" },
                  "scheduledTime": "2026-06-11T00:00:00Z"
                }
                """);
        // Deep, order-independent equality — and proves payload is a JSON object, not a string.
        assertThat(body).isEqualTo(expected);
    }
}
