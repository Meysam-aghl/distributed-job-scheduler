package com.aghlmand.job_scheduler.application.port.in;

/**
 * Detect due jobs, claim them, and enqueue an outbox row for each — all in one
 * transaction. Invoked on a fixed tick by a scheduled driver in the {@code config} layer;
 * the actual publish to the broker is the relay's job, not this use case's.
 */
public interface PollAndDispatchUseCase {

    /**
     * Claim up to one batch of due jobs (transitioning them to {@code IN_FLIGHT}) and write
     * their outbox entries atomically.
     *
     * @return the number of jobs claimed and enqueued on this tick.
     */
    int pollAndDispatch();
}
