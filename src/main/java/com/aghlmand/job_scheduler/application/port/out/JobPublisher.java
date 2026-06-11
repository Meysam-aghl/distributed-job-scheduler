package com.aghlmand.job_scheduler.application.port.out;

import com.aghlmand.job_scheduler.domain.model.OutboxMessage;

import java.util.List;
import java.util.UUID;

/**
 * Outbound port for the relay's transport: publishes outbox messages to the broker and
 * reports, per message, whether the broker confirmedIds receipt. Implemented by a messaging
 * adapter (RabbitMQ with publisher confirms).
 *
 * <p>A message counts as {@link PublishResult#confirmedIds() confirmedIds} only on a broker ACK;
 * a nack, a confirm timeout, or a send error counts as {@link PublishResult#failedIds() failedIds}.
 * The use case deletes confirmedIds rows and bumps the dispatch counter on failedIds ones, so the
 * "delete only on confirm" rule that makes delivery at-least-once lives here at the seam.
 */
public interface JobPublisher {

    /**
     * Publish each message (routing key = {@code jobType}, correlation id = the outbox row id)
     * and wait for broker confirms.
     *
     * @return the outbox-row ids partitioned into confirmedIds and failedIds.
     */
    PublishResult publish(List<OutboxMessage> messages);

    /** Outcome of a publish batch, keyed by outbox-row id. */
    record PublishResult(List<UUID> confirmedIds, List<UUID> failedIds) {
    }
}
