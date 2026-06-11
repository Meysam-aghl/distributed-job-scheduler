package com.aghlmand.job_scheduler.adapter.out.persistence;

import com.aghlmand.job_scheduler.domain.model.Job;

/** Translates between the domain {@link Job} and its JPA representation. */
final class JobEntityMapper {

    private JobEntityMapper() {
    }

    static JobJpaEntity toEntity(Job job) {
        return new JobJpaEntity(
                job.getId(),
                job.getName(),
                job.getJobType(),
                job.getPayload(),
                job.getStatus(),
                job.getNextRunAt(),
                job.getScheduledFor(),
                job.getExecutionAttempts(),
                job.getMaxAttempts(),
                job.getBackoffBaseMs(),
                job.getBackoffMaxMs(),
                job.getCreatedAt(),
                job.getUpdatedAt());
    }

    static Job toDomain(JobJpaEntity entity) {
        return Job.rehydrate(
                entity.getId(),
                entity.getName(),
                entity.getJobType(),
                entity.getPayload(),
                entity.getStatus(),
                entity.getNextRunAt(),
                entity.getScheduledFor(),
                entity.getExecutionAttempts(),
                entity.getMaxAttempts(),
                entity.getBackoffBaseMs(),
                entity.getBackoffMaxMs(),
                entity.getCreatedAt(),
                entity.getUpdatedAt());
    }
}
