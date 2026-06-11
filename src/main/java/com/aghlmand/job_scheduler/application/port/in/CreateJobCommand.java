package com.aghlmand.job_scheduler.application.port.in;

import java.time.Instant;

/**
 * Input data for creating a job, decoupled from any transport (HTTP) concern.
 * {@code payload} is opaque raw JSON. Nullable fields are resolved by the domain.
 */
public record CreateJobCommand(
        String name,
        String jobType,
        String payload,
        Integer maxAttempts,
        Long backoffBaseMs,
        Long backoffMaxMs,
        Instant firstRunAt
) {
}
