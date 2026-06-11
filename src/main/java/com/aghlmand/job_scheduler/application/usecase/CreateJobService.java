package com.aghlmand.job_scheduler.application.usecase;

import com.aghlmand.job_scheduler.application.port.in.CreateJobCommand;
import com.aghlmand.job_scheduler.application.port.in.CreateJobUseCase;
import com.aghlmand.job_scheduler.application.port.out.JobRepository;
import com.aghlmand.job_scheduler.domain.model.Job;

/**
 * Interactor for {@link CreateJobUseCase}. Builds a domain {@link Job} (which enforces
 * its own invariants) and hands it to the repository port. No framework dependencies —
 * it is wired into Spring from the {@code config} package.
 */
public class CreateJobService implements CreateJobUseCase {

    private final JobRepository jobRepository;

    public CreateJobService(JobRepository jobRepository) {
        this.jobRepository = jobRepository;
    }

    @Override
    public Job createJob(CreateJobCommand command) {
        Job job = Job.create(
                command.name(),
                command.jobType(),
                command.payload(),
                command.maxAttempts(),
                command.backoffBaseMs(),
                command.backoffMaxMs(),
                command.firstRunAt());

        return jobRepository.save(job);
    }
}
