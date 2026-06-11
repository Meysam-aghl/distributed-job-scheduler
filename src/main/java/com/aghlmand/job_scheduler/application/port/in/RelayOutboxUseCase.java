package com.aghlmand.job_scheduler.application.port.in;

/**
 * Claim a batch of unsent outbox rows, publish them to the broker with confirms, and settle
 * each one — delete on confirm, or bump the dispatch counter (and eventually park) on failure.
 * Invoked on a fixed tick by a scheduled driver in the {@code config} layer. This is the
 * dispatch-reliability half of the design; it owns {@code publish_attempts}, never the job's
 * {@code execution_attempts}.
 */
public interface RelayOutboxUseCase {

    /**
     * Publish up to one batch of pending outbox rows.
     *
     * @return the number of rows claimed and attempted on this tick.
     */
    int relayOnce();
}
