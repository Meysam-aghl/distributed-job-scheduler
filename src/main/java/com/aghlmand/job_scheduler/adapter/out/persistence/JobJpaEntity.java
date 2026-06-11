package com.aghlmand.job_scheduler.adapter.out.persistence;

import com.aghlmand.job_scheduler.domain.model.JobStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA mapping for the {@code jobs} table. This is a persistence detail and is kept
 * separate from the domain {@link com.aghlmand.job_scheduler.domain.model.Job}; the
 * {@link JobEntityMapper} translates between the two.
 *
 * <p>Only the columns populated by the create-job flow are mapped. Poller-owned columns
 * ({@code claim_expires_at}, {@code last_status}, {@code last_error}, {@code version})
 * keep their DB defaults and are mapped in later tasks.
 */
@Entity
@Table(name = "jobs")
public class JobJpaEntity {

    @Id
    private UUID id;

    @Column(nullable = false)
    private String name;

    @Column(name = "job_type", nullable = false)
    private String jobType;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    private String payload;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private JobStatus status;

    @Column(name = "next_run_at", nullable = false)
    private Instant nextRunAt;

    @Column(name = "scheduled_for", nullable = false)
    private Instant scheduledFor;

    @Column(name = "execution_attempts", nullable = false)
    private int executionAttempts;

    @Column(name = "max_attempts", nullable = false)
    private int maxAttempts;

    @Column(name = "backoff_base_ms", nullable = false)
    private long backoffBaseMs;

    @Column(name = "backoff_max_ms")
    private Long backoffMaxMs;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected JobJpaEntity() {
        // for JPA
    }

    public JobJpaEntity(UUID id, String name, String jobType, String payload,
                        JobStatus status, Instant nextRunAt, Instant scheduledFor,
                        int executionAttempts, int maxAttempts, long backoffBaseMs, Long backoffMaxMs,
                        Instant createdAt, Instant updatedAt) {
        this.id = id;
        this.name = name;
        this.jobType = jobType;
        this.payload = payload;
        this.status = status;
        this.nextRunAt = nextRunAt;
        this.scheduledFor = scheduledFor;
        this.executionAttempts = executionAttempts;
        this.maxAttempts = maxAttempts;
        this.backoffBaseMs = backoffBaseMs;
        this.backoffMaxMs = backoffMaxMs;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
    }

    public UUID getId()                   { return id; }
    public String getName()               { return name; }
    public String getJobType()            { return jobType; }
    public String getPayload()            { return payload; }
    public JobStatus getStatus()          { return status; }
    public Instant getNextRunAt()         { return nextRunAt; }
    public Instant getScheduledFor()      { return scheduledFor; }
    public int getExecutionAttempts()     { return executionAttempts; }
    public int getMaxAttempts()           { return maxAttempts; }
    public long getBackoffBaseMs()        { return backoffBaseMs; }
    public Long getBackoffMaxMs()         { return backoffMaxMs; }
    public Instant getCreatedAt()         { return createdAt; }
    public Instant getUpdatedAt()         { return updatedAt; }
}
