package com.aghlmand.job_scheduler.config;

import org.springframework.amqp.core.TopicExchange;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RabbitMQ topology owned by the scheduler. The relay publishes to a durable topic exchange
 * with the {@code job_type} as the routing key; per-type worker queues and the DLX/parking
 * topology belong to the worker side and the result-feedback path (declared with those tasks),
 * so are intentionally not declared here.
 *
 * <p>This is the relay's publish topology, so it is declared only where the relay runs —
 * gated by {@code scheduler.relay.enabled} (default on). See docs/architecture.md §11.
 */
@Configuration
@ConditionalOnProperty(name = "scheduler.relay.enabled", matchIfMissing = true)
public class RabbitTopologyConfig {

    @Bean
    TopicExchange jobsExchange(@Value("${scheduler.relay.exchange}") String exchange) {
        return new TopicExchange(exchange, true, false); // durable, not auto-delete
    }
}
