package com.aghlmand.job_scheduler.domain.service;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Instant;
import java.util.random.RandomGenerator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the pure {@link RetryPolicy} domain rules (docs/architecture.md §7.4):
 * exponential backoff {@code base * 2^attempt} with bounded jitter and an optional cap, plus the
 * exhaustion boundary. Randomness is injected, so every assertion here is deterministic.
 */
class RetryPolicyTest {

    private static final Instant NOW = Instant.parse("2026-06-11T00:00:00Z");
    private static final long BASE_MS = 1000L;

    /** A {@link RandomGenerator} whose {@code nextDouble()} always returns a fixed value. */
    private static RetryPolicy policyWithJitter(double fixedNextDouble) {
        return new RetryPolicy(new RandomGenerator() {
            @Override public long nextLong()     { return 0L; }
            @Override public double nextDouble()  { return fixedNextDouble; }
        });
    }

    @Test
    void constructorRejectsNullRandom() {
        assertThatThrownBy(() -> new RetryPolicy(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @ParameterizedTest(name = "attempts={0}, max={1} -> exhausted={2}")
    @CsvSource({
            "0, 5, false",
            "3, 5, false",
            "4, 5, true",   // attempt 4 is the 5th and final attempt
            "5, 5, true",
            "0, 1, true",   // single-attempt job: the first failure exhausts it
    })
    void isExhaustedHonoursTheBoundary(int currentAttempts, int maxAttempts, boolean expected) {
        assertThat(policyWithJitter(0.0).isExhausted(currentAttempts, maxAttempts))
                .isEqualTo(expected);
    }

    @Test
    void backoffGrowsExponentiallyWithZeroJitter() {
        RetryPolicy policy = policyWithJitter(0.0); // no jitter added

        // base * 2^attempt: 1000, 2000, 4000, 8000 ms
        assertThat(policy.nextRunAt(NOW, 0, BASE_MS, null)).isEqualTo(NOW.plusMillis(1000));
        assertThat(policy.nextRunAt(NOW, 1, BASE_MS, null)).isEqualTo(NOW.plusMillis(2000));
        assertThat(policy.nextRunAt(NOW, 2, BASE_MS, null)).isEqualTo(NOW.plusMillis(4000));
        assertThat(policy.nextRunAt(NOW, 3, BASE_MS, null)).isEqualTo(NOW.plusMillis(8000));
    }

    @Test
    void maxJitterAddsTenPercent() {
        RetryPolicy policy = policyWithJitter(1.0); // full jitter

        // attempt 1: 2000 * (1 + 0.10 * 1.0) = 2200 ms
        assertThat(policy.nextRunAt(NOW, 1, BASE_MS, null)).isEqualTo(NOW.plusMillis(2200));
    }

    @Test
    void delayStaysWithinJitterBoundsForAnyRandomValue() {
        long baseDelay = BASE_MS * 4; // attempt 2 -> 4000 ms before jitter

        for (double r : new double[] {0.0, 0.25, 0.5, 0.99, 1.0}) {
            long delayMs = policyWithJitter(r).nextRunAt(NOW, 2, BASE_MS, null).toEpochMilli()
                    - NOW.toEpochMilli();
            assertThat(delayMs)
                    .as("jitter must never shrink the backoff and never exceed +10%%")
                    .isBetween(baseDelay, baseDelay + (long) (baseDelay * 0.10));
        }
    }

    @Test
    void capLimitsTheBackoffWhenProvided() {
        RetryPolicy policy = policyWithJitter(1.0);
        long capMs = 3000L;

        // attempt 5 would be 32000 ms (+ jitter); the cap clamps it to 3000 ms.
        assertThat(policy.nextRunAt(NOW, 5, BASE_MS, capMs))
                .isEqualTo(NOW.plusMillis(capMs));
    }

    @Test
    void capDoesNotLowerASmallBackoff() {
        RetryPolicy policy = policyWithJitter(0.0);
        long capMs = 10_000L;

        // attempt 0 -> 1000 ms, well under the 10s cap, so the cap is inert.
        assertThat(policy.nextRunAt(NOW, 0, BASE_MS, capMs))
                .isEqualTo(NOW.plusMillis(1000));
    }
}
