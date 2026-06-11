package com.aghlmand.job_scheduler.application.port.in;

/**
 * Feed a worker's execution result back into the job's lifecycle: complete it, reschedule it
 * with backoff, or terminate it once retries are exhausted. Invoked by the Result Consumer
 * inbound adapter ({@code @RabbitListener} on {@code jobs.results}).
 *
 * <p>Idempotent: results for a job that is no longer {@code IN_FLIGHT} (duplicate delivery, or
 * already advanced by the recovery sweep) are ignored.
 */
public interface HandleJobResultUseCase {

    Disposition handle(JobResultCommand command);

    /** What the use case did with a result — returned for logging and assertions. */
    enum Disposition {
        COMPLETED,
        RETRY_SCHEDULED,
        FAILED_EXHAUSTED,
        IGNORED
    }
}
