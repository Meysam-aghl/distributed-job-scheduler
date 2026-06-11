package com.aghlmand.job_scheduler.domain.model;

/**
 * Lifecycle state of a job. Only {@code ACTIVE} is reachable via the create API;
 * the remaining states are driven by the poller/result paths in later tasks.
 */
public enum JobStatus {
    ACTIVE,
    IN_FLIGHT,
    COMPLETED,
    FAILED,
    PAUSED
}
