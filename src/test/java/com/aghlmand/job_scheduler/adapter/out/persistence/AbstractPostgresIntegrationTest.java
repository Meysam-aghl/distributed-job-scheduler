package com.aghlmand.job_scheduler.adapter.out.persistence;

import org.flywaydb.core.Flyway;
import org.springframework.boot.jdbc.test.autoconfigure.AutoConfigureTestDatabase;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.PostgreSQLContainer;

/**
 * Base for persistence-adapter integration tests: boots a real PostgreSQL (the native
 * {@code FOR UPDATE SKIP LOCKED} / {@code RETURNING} queries and {@code jsonb} columns cannot be
 * exercised on an embedded DB) and points Spring's datasource at it.
 *
 * <p>The production V1/V2 migrations are applied once, programmatically via the Flyway API, so the
 * tests validate against the real schema without depending on which auto-configuration a given
 * test slice happens to import. Spring's own Flyway is therefore disabled and Hibernate owns no DDL.
 *
 * <p>The container is a JVM-wide singleton started once and reused across every IT subclass
 * (Testcontainers' Ryuk reaper stops it at JVM exit), so the suite pays the startup cost once.
 */
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
abstract class AbstractPostgresIntegrationTest {

    @SuppressWarnings("resource") // deliberately never closed — reused for the whole JVM
    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>("postgres:16-alpine");

    static {
        POSTGRES.start();
        Flyway.configure()
                .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration")
                .load()
                .migrate();
    }

    @DynamicPropertySource
    static void datasourceProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        // Schema is owned by the migrations applied above, not by Spring or Hibernate.
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "none");
        registry.add("spring.flyway.enabled", () -> "false");
    }
}
