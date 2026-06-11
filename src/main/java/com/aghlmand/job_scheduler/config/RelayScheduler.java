package com.aghlmand.job_scheduler.config;

import com.aghlmand.job_scheduler.application.port.in.RelayOutboxUseCase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * The relay's tick: a scheduled driver that invokes {@link RelayOutboxUseCase} on a fixed
 * delay. Holds no logic of its own — it only drives the use case and guards the tick so a
 * transient broker/DB failure doesn't kill the scheduling thread.
 *
 * <p>Belongs to the {@code scheduler} runtime role; gated by {@code scheduler.relay.enabled}
 * (default on). See docs/architecture.md §11.
 */
@Component
@ConditionalOnProperty(name = "scheduler.relay.enabled", matchIfMissing = true)
public class RelayScheduler {

    private static final Logger log = LoggerFactory.getLogger(RelayScheduler.class);

    private final RelayOutboxUseCase relayOutboxUseCase;

    public RelayScheduler(RelayOutboxUseCase relayOutboxUseCase) {
        this.relayOutboxUseCase = relayOutboxUseCase;
    }

    @Scheduled(fixedDelayString = "${scheduler.relay.interval-ms:1000}")
    public void tick() {
        try {
            int relayed = relayOutboxUseCase.relayOnce();
            if (relayed > 0) {
                log.debug("event=relay_tick relayed={}", relayed);
            }
        } catch (Exception e) {
            log.error("event=relay_tick_failed", e);
        }
    }
}
