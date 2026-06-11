package com.aghlmand.job_scheduler.adapter.out.persistence;

import com.aghlmand.job_scheduler.domain.model.OutboxMessage;

/** Translates the domain {@link OutboxMessage} to its JPA representation. */
final class OutboxEntityMapper {

    private OutboxEntityMapper() {
    }

    static OutboxJpaEntity toEntity(OutboxMessage message) {
        return new OutboxJpaEntity(
                message.getJobId(),
                message.getOccurrenceId(),
                message.getJobType(),
                message.getPayload(),
                message.getScheduledTime());
    }

    static OutboxMessage toDomain(OutboxJpaEntity entity) {
        return OutboxMessage.existing(
                entity.getId(),
                entity.getJobId(),
                entity.getOccurrenceId(),
                entity.getJobType(),
                entity.getPayload(),
                entity.getScheduledTime(),
                entity.getPublishAttempts());
    }
}
