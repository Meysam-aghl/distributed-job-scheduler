package com.aghlmand.job_scheduler.config;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Result-feedback topology owned by the consumer role: the durable {@code jobs.results} queue
 * the Result Consumer listens on. Workers publish results to the default exchange with the
 * routing key equal to the queue name, so no explicit binding is needed.
 *
 * <p>Declared only where the consumer runs — gated by {@code scheduler.consumer.enabled}
 * (default on). See docs/architecture.md §11.
 */
@Configuration
@ConditionalOnProperty(name = "scheduler.consumer.enabled", matchIfMissing = true)
public class RabbitResultTopologyConfig {

    @Bean
    Queue jobsResultsQueue(@Value("${scheduler.consumer.queue}") String queue) {
        return QueueBuilder.durable(queue).build();
    }
}
