package com.aghlmand.job_scheduler.adapter.out.persistence;

import com.aghlmand.job_scheduler.application.port.out.JobRepository;
import com.aghlmand.job_scheduler.domain.model.Job;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Component
public class JobPersistenceAdapter implements JobRepository {

    private final JobJpaRepository jpaRepository;

    public JobPersistenceAdapter(JobJpaRepository jpaRepository) {
        this.jpaRepository = jpaRepository;
    }

    @Override
    public Job save(Job job) {
        JobJpaEntity saved = jpaRepository.save(JobEntityMapper.toEntity(job));
        return JobEntityMapper.toDomain(saved);
    }

    @Override
    public List<Job> claimDueJobs(int batchSize, long leaseMillis) {
        return jpaRepository.claimDueJobs(batchSize, leaseMillis).stream()
                .map(JobEntityMapper::toDomain)
                .toList();
    }

    @Override
    public Optional<Job> findById(UUID jobId) {
        return jpaRepository.findById(jobId).map(JobEntityMapper::toDomain);
    }

    @Override
    public int markCompleted(UUID jobId) {
        return jpaRepository.markCompleted(jobId);
    }

    @Override
    public int rescheduleForRetry(UUID jobId, Instant nextRunAt, String error) {
        return jpaRepository.rescheduleForRetry(jobId, nextRunAt, error);
    }

    @Override
    public int failPermanently(UUID jobId, String error) {
        return jpaRepository.failPermanently(jobId, error);
    }
}
