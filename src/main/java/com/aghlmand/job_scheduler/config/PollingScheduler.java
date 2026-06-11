package com.aghlmand.job_scheduler.config;

import com.aghlmand.job_scheduler.application.port.in.PollAndDispatchUseCase;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * The poller's tick: a scheduled driver that invokes {@link PollAndDispatchUseCase} on a
 * fixed delay. Holds no logic of its own — it only drives the use case and guards the tick
 * so a transient failure doesn't kill the scheduling thread.
 *
 * <p>Belongs to the {@code scheduler} runtime role; gated by {@code scheduler.poller.enabled}
 * (default on). See docs/architecture.md §11.
 */
@Component
@ConditionalOnProperty(name = "scheduler.poller.enabled", matchIfMissing = true)
public class PollingScheduler {

    private static final Logger log = LoggerFactory.getLogger(PollingScheduler.class);

    private final PollAndDispatchUseCase pollAndDispatchUseCase;

    public PollingScheduler(PollAndDispatchUseCase pollAndDispatchUseCase) {
        this.pollAndDispatchUseCase = pollAndDispatchUseCase;
    }

    @Scheduled(fixedDelayString = "${scheduler.poller.interval-ms:1000}")
    public void tick() {
        try {
            int claimed = pollAndDispatchUseCase.pollAndDispatch();
            if (claimed > 0) {
                log.debug("event=poll_tick claimed={}", claimed);
            }
        } catch (Exception e) {
            log.error("event=poll_tick_failed", e);
        }
    }
}
