package com.aghlmand.job_scheduler.config;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Result-feedback topology owned by the consumer role. Workers publish results to the default
 * exchange with the routing key equal to the queue name, so no explicit binding is needed.
 *
 * <p>{@code jobs.results} is a <b>quorum</b> queue with a poison-message safety net: after
 * {@code x-delivery-limit} redeliveries (driven by repeated transient failures in the consumer)
 * the broker dead-letters the message — and the consumer also rejects-without-requeue for
 * permanently malformed messages. Both land in {@code jobs.results.dlq} via the default exchange
 * ({@code x-dead-letter-exchange=""}, routing key = the DLQ name) for operator inspection.
 *
 * <p>Declared only where the consumer runs — gated by {@code scheduler.consumer.enabled}
 * (default on). See docs/architecture.md §6, §11.
 */
@Configuration
@ConditionalOnProperty(name = "scheduler.consumer.enabled", matchIfMissing = true)
public class RabbitResultTopologyConfig {

    @Bean
    Queue jobsResultsQueue(@Value("${scheduler.consumer.queue}") String queue,
                           @Value("${scheduler.consumer.dlq}") String dlq,
                           @Value("${scheduler.consumer.delivery-limit}") int deliveryLimit) {
        return QueueBuilder.durable(queue)
                .quorum()
                .withArgument("x-delivery-limit", deliveryLimit)
                .withArgument("x-dead-letter-exchange", "")        // default exchange
                .withArgument("x-dead-letter-routing-key", dlq)    // route to the DLQ by name
                .build();
    }

    @Bean
    Queue jobsResultsDlq(@Value("${scheduler.consumer.dlq}") String dlq) {
        return QueueBuilder.durable(dlq).build();
    }
}
