package com.aghlmand.job_scheduler.application.port.in;

/** The outcome a worker reports for a job occurrence on the {@code jobs.results} channel. */
public enum ExecutionOutcome {
    SUCCEEDED,
    FAILED
}
