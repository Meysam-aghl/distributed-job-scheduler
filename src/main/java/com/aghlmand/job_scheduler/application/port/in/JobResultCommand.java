package com.aghlmand.job_scheduler.application.port.in;

import java.util.UUID;

/**
 * A worker's execution result, normalised for the {@link HandleJobResultUseCase}. The
 * {@code occurrenceId} is carried for traceability; the job-state transition keys off
 * {@code jobId} (guarded by {@code IN_FLIGHT}). {@code error} is present only for failures.
 */
public record JobResultCommand(UUID occurrenceId, UUID jobId, ExecutionOutcome outcome, String error) {

    public JobResultCommand {
        if (jobId == null) {
            throw new IllegalArgumentException("jobId must not be null");
        }
        if (outcome == null) {
            throw new IllegalArgumentException("outcome must not be null");
        }
    }
}
