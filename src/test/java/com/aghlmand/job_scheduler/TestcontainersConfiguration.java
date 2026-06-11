package com.aghlmand.job_scheduler;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Supplies a real PostgreSQL to {@code @SpringBootTest} contexts via {@code @ServiceConnection},
 * so Boot wires the datasource at the container automatically. With this in place Flyway runs the
 * real migrations and Hibernate's {@code ddl-auto=validate} verifies the entities against them —
 * i.e. the context-load test exercises the actual production schema rather than needing a manually
 * provisioned database.
 */
@TestConfiguration(proxyBeanMethods = false)
public class TestcontainersConfiguration {

    @Bean
    @ServiceConnection
    @SuppressWarnings("resource") // Spring manages the container lifecycle as a bean
    PostgreSQLContainer<?> postgresContainer() {
        return new PostgreSQLContainer<>("postgres:16-alpine");
    }
}
