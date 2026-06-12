package com.aghlmand.job_scheduler.application.port.out;

import com.aghlmand.job_scheduler.domain.model.DeadLetter;

/** Outbound port for persisting operator-facing dead letters. Implemented by a persistence adapter. */
public interface DeadLetterRepository {

    /** Persist a dead-letter record for an execution-exhausted job. */
    void save(DeadLetter deadLetter);
}
