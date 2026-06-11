package com.aghlmand.job_scheduler.adapter.out.persistence;

import com.aghlmand.job_scheduler.application.port.out.OutboxRepository;
import com.aghlmand.job_scheduler.domain.model.OutboxMessage;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

@Component
public class OutboxPersistenceAdapter implements OutboxRepository {

    private final OutboxJpaRepository jpaRepository;

    public OutboxPersistenceAdapter(OutboxJpaRepository jpaRepository) {
        this.jpaRepository = jpaRepository;
    }

    @Override
    public void saveAll(List<OutboxMessage> messages) {
        jpaRepository.saveAll(messages.stream()
                .map(OutboxEntityMapper::toEntity)
                .toList());
    }

    @Override
    public List<OutboxMessage> claimUnsent(int batchSize) {
        return jpaRepository.claimUnsent(batchSize).stream()
                .map(OutboxEntityMapper::toDomain)
                .toList();
    }

    @Override
    public void deleteByIds(List<UUID> ids) {
        if (ids.isEmpty()) {
            return;
        }
        jpaRepository.deleteByIds(ids);
    }

    @Override
    public void recordPublishFailures(List<UUID> ids, int maxPublishAttempts) {
        if (ids.isEmpty()) {
            return;
        }
        jpaRepository.recordPublishFailures(ids, maxPublishAttempts);
    }
}
