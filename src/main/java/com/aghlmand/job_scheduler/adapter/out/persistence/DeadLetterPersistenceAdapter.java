package com.aghlmand.job_scheduler.adapter.out.persistence;

import com.aghlmand.job_scheduler.application.port.out.DeadLetterRepository;
import com.aghlmand.job_scheduler.domain.model.DeadLetter;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.List;

/**
 * Persists {@link DeadLetter}s to {@code job_dead_letter}. Renders the domain's single
 * {@code finalError} into the {@code error_trace} jsonb as a one-element array.
 *
 * <p>Limitation: the job row only retains {@code last_error}, so {@code error_trace} currently
 * holds just the final attempt's error, not every attempt's. Capturing the full per-attempt
 * history would need an attempts log (future work).
 */
@Component
public class DeadLetterPersistenceAdapter implements DeadLetterRepository {

    private final DeadLetterJpaRepository jpaRepository;
    private final JsonMapper jsonMapper;

    public DeadLetterPersistenceAdapter(DeadLetterJpaRepository jpaRepository, JsonMapper jsonMapper) {
        this.jpaRepository = jpaRepository;
        this.jsonMapper = jsonMapper;
    }

    @Override
    public void save(DeadLetter deadLetter) {
        List<String> errors = deadLetter.getFinalError() != null
                ? List.of(deadLetter.getFinalError())
                : List.of();
        String errorTrace = jsonMapper.writeValueAsString(errors);
        jpaRepository.save(new DeadLetterJpaEntity(
                deadLetter.getJobId(), deadLetter.getPayload(), errorTrace, deadLetter.getLastAttemptAt()));
    }
}
