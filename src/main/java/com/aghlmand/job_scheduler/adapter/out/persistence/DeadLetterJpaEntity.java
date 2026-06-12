package com.aghlmand.job_scheduler.adapter.out.persistence;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.UUID;

/**
 * JPA mapping for {@code job_dead_letter}. The id is Hibernate-generated (plain insert). The
 * DB-defaulted columns ({@code requeue_allowed}, {@code created_at}) are mapped read-only so
 * they take their defaults, mirroring {@link OutboxJpaEntity}.
 */
@Entity
@Table(name = "job_dead_letter")
public class DeadLetterJpaEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "job_id", nullable = false)
    private UUID jobId;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "payload", nullable = false, columnDefinition = "jsonb")
    private String payload;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(name = "error_trace", nullable = false, columnDefinition = "jsonb")
    private String errorTrace;

    @Column(name = "last_attempt_at", nullable = false)
    private Instant lastAttemptAt;

    @Column(name = "requeue_allowed", nullable = false, insertable = false, updatable = false)
    private boolean requeueAllowed;

    @Column(name = "created_at", nullable = false, insertable = false, updatable = false)
    private Instant createdAt;

    protected DeadLetterJpaEntity() {
        // for JPA
    }

    public DeadLetterJpaEntity(UUID jobId, String payload, String errorTrace, Instant lastAttemptAt) {
        this.jobId = jobId;
        this.payload = payload;
        this.errorTrace = errorTrace;
        this.lastAttemptAt = lastAttemptAt;
    }

    public UUID getId()               { return id; }
    public UUID getJobId()            { return jobId; }
    public String getPayload()        { return payload; }
    public String getErrorTrace()     { return errorTrace; }
    public Instant getLastAttemptAt() { return lastAttemptAt; }
    public boolean isRequeueAllowed() { return requeueAllowed; }
    public Instant getCreatedAt()     { return createdAt; }
}
