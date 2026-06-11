package com.aghlmand.job_scheduler.application.port.out;

import java.util.function.Supplier;

/**
 * Runs a unit of work inside a single transaction. This keeps the {@code application} layer
 * free of any framework transaction API while still letting a use case commit the job-state
 * change and the outbox insert atomically. Implemented by an infrastructure adapter.
 */
public interface TransactionRunner {

    <T> T execute(Supplier<T> work);
}
