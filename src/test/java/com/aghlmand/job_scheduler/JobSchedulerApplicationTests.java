package com.aghlmand.job_scheduler;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;

/**
 * Smoke test that the full application context wires together against a real PostgreSQL (provided
 * by {@link TestcontainersConfiguration}). The scheduled drivers and the result listener are
 * switched off so the context loads without reaching for a message broker — this verifies bean
 * wiring, Flyway migration, and JPA entity/schema validation, not the broker-facing paths.
 */
@SpringBootTest(properties = {
        "scheduler.poller.enabled=false",
        "scheduler.relay.enabled=false",
        "scheduler.recovery.enabled=false",
        "scheduler.consumer.enabled=false"
})
@Import(TestcontainersConfiguration.class)
class JobSchedulerApplicationTests {

    @Test
    void contextLoads() {
    }

}
