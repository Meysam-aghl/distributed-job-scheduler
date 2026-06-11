package com.aghlmand.job_scheduler.adapter.in.web.dto;

import com.aghlmand.job_scheduler.domain.model.JobStatus;

import java.time.Instant;
import java.util.UUID;

/** HTTP representation of a job returned to API clients. */
public record JobResponse(
        UUID id,
        String name,
        String jobType,
        String payload,
        JobStatus status,
        Integer maxAttempts,
        Long backoffBaseMs,
        Long backoffMaxMs,
        Instant nextRunAt,
        Instant scheduledFor,
        Instant createdAt
) {
}
