package com.aghlmand.job_scheduler.adapter.in.web.dto;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.time.Instant;

/**
 * HTTP request body for creating a job. Structural validation lives here (Bean
 * Validation); schedule-type-specific rules are enforced by the domain.
 *
 * @param payload arbitrary JSON object meaningful to the worker, opaque to the scheduler.
 * @param firstRunAt optional first-due time (ISO-8601); defaults to now when omitted.
 */
public record CreateJobRequest(

        @NotBlank
        String name,

        @NotBlank
        String jobType,

        @NotNull
        JsonNode payload,

        @Positive
        Integer maxAttempts,

        @Positive
        Long backoffBaseMs,

        @Positive
        Long backoffMaxMs,

        Instant firstRunAt
) {
}
