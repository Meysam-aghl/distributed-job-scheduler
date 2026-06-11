package com.aghlmand.job_scheduler.domain.service;

import java.time.Instant;
import java.util.random.RandomGenerator;

/**
 * Pure retry/backoff rules for a failed execution — the domain's answer to "given this job
 * just failed, when (if ever) should it run again?". No I/O, no framework: fully unit-testable.
 * The randomness used for jitter is injected so tests can seed it.
 *
 * <p>The math mirrors docs/architecture.md §7.4: exponential backoff
 * {@code base * 2^executionAttempts} (using the pre-increment attempt count), with up to
 * {@value #JITTER_FRACTION} jitter, capped at {@code backoffMaxMs} when present.
 */
public final class RetryPolicy {

    /** Maximum positive jitter added on top of the computed backoff, as a fraction. */
    private static final double JITTER_FRACTION = 0.10;

    private final RandomGenerator random;

    public RetryPolicy(RandomGenerator random) {
        if (random == null) {
            throw new IllegalArgumentException("random must not be null");
        }
        this.random = random;
    }

    /**
     * Whether this failure exhausts the job's execution budget. {@code currentExecutionAttempts}
     * is the count <em>before</em> recording this failure, so the failure being handled is
     * attempt {@code currentExecutionAttempts + 1}.
     */
    public boolean isExhausted(int currentExecutionAttempts, int maxAttempts) {
        return currentExecutionAttempts + 1 >= maxAttempts;
    }

    /**
     * The next due time for a job that just failed and still has retries left.
     *
     * @param now                     reference time (injected so it stays I/O-free)
     * @param currentExecutionAttempts attempts recorded before this failure (0 on first failure)
     * @param backoffBaseMs           base delay in millis
     * @param backoffMaxMs            optional cap in millis; {@code null} means uncapped
     */
    public Instant nextRunAt(Instant now, int currentExecutionAttempts,
                             long backoffBaseMs, Long backoffMaxMs) {
        double jittered = backoffBaseMs
                * Math.pow(2.0, currentExecutionAttempts)
                * (1.0 + JITTER_FRACTION * random.nextDouble());
        double capped = backoffMaxMs != null ? Math.min(jittered, (double) backoffMaxMs) : jittered;
        long delayMs = (long) Math.min(capped, (double) Long.MAX_VALUE);
        return now.plusMillis(delayMs);
    }
}
