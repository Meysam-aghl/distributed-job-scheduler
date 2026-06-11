package com.aghlmand.job_scheduler.domain.model;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Unit tests for the {@link Job#create} aggregate factory — the invariant boundary for new jobs:
 * required text fields, positive retry/backoff settings, defaults for nullable settings, and the
 * initial {@code ACTIVE} state with {@code nextRunAt == scheduledFor}.
 */
class JobTest {

    private static Job createWith(String name, String jobType, String payload) {
        return Job.create(name, jobType, payload, null, null, null, null);
    }

    @Test
    void createsActiveJobWithDefaultsAndAlignedTimes() {
        Instant firstRun = Instant.parse("2026-06-12T09:00:00Z");
        Job job = Job.create("nightly", "email.send", "{}", null, null, null, firstRun);

        assertThat(job.getStatus()).isEqualTo(JobStatus.ACTIVE);
        assertThat(job.getExecutionAttempts()).isZero();
        assertThat(job.getMaxAttempts()).isEqualTo(5);      // DEFAULT_MAX_ATTEMPTS
        assertThat(job.getBackoffBaseMs()).isEqualTo(1000L); // DEFAULT_BACKOFF_BASE_MS
        assertThat(job.getBackoffMaxMs()).isNull();
        assertThat(job.getId()).isNotNull();
        // A brand-new job's stable scheduledFor matches its first nextRunAt.
        assertThat(job.getNextRunAt()).isEqualTo(firstRun);
        assertThat(job.getScheduledFor()).isEqualTo(firstRun);
    }

    @Test
    void nullFirstRunAtSchedulesImmediately() {
        Instant before = Instant.now();
        Job job = createWith("now", "email.send", "{}");
        Instant after = Instant.now();

        assertThat(job.getNextRunAt()).isBetween(before, after);
        assertThat(job.getScheduledFor()).isEqualTo(job.getNextRunAt());
    }

    @Test
    void retainsExplicitRetrySettings() {
        Job job = Job.create("j", "email.send", "{}", 3, 500L, 60_000L, null);

        assertThat(job.getMaxAttempts()).isEqualTo(3);
        assertThat(job.getBackoffBaseMs()).isEqualTo(500L);
        assertThat(job.getBackoffMaxMs()).isEqualTo(60_000L);
    }

    @Test
    void rejectsBlankName() {
        assertThatThrownBy(() -> createWith("  ", "email.send", "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("name");
    }

    @Test
    void rejectsBlankJobType() {
        assertThatThrownBy(() -> createWith("j", "", "{}"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("jobType");
    }

    @Test
    void rejectsBlankPayload() {
        assertThatThrownBy(() -> createWith("j", "email.send", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("payload");
    }

    @Test
    void rejectsNonPositiveMaxAttempts() {
        assertThatThrownBy(() -> Job.create("j", "email.send", "{}", 0, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxAttempts");
    }

    @Test
    void rejectsNonPositiveBackoffBase() {
        assertThatThrownBy(() -> Job.create("j", "email.send", "{}", null, 0L, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("backoffBaseMs");
    }

    @Test
    void rejectsNonPositiveBackoffMax() {
        assertThatThrownBy(() -> Job.create("j", "email.send", "{}", null, null, -1L, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("backoffMaxMs");
    }
}
