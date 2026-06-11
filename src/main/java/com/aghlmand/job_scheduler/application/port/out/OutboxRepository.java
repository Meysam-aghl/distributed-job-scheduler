package com.aghlmand.job_scheduler.application.port.out;

import com.aghlmand.job_scheduler.domain.model.OutboxMessage;

import java.util.List;
import java.util.UUID;

/** Outbound port for the transactional outbox. Implemented by a persistence adapter. */
public interface OutboxRepository {

    /** Persist a batch of outbox entries within the caller's transaction. */
    void saveAll(List<OutboxMessage> messages);

    /**
     * Atomically claim up to {@code batchSize} unsent ({@code NEW}) outbox rows for dispatch,
     * oldest first, using {@code FOR UPDATE SKIP LOCKED} so concurrent relays claim disjoint
     * rows. The rows stay locked for the caller's transaction (the publish happens while the
     * lock is held), so a crash mid-publish rolls back and leaves them {@code NEW} to retry.
     */
    List<OutboxMessage> claimUnsent(int batchSize);

    /** Delete the given outbox rows — called only for broker-confirmedIds messages. */
    void deleteByIds(List<UUID> ids);

    /**
     * Record a failedIds dispatch for each row: increment {@code publish_attempts} and, once it
     * reaches {@code maxPublishAttempts}, move the row to {@code PARKED} so the unsent scan
     * stops retrying it and an operator can intervene. Rows below the cap stay {@code NEW}.
     */
    void recordPublishFailures(List<UUID> ids, int maxPublishAttempts);
}
