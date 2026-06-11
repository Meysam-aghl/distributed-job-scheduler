package com.aghlmand.job_scheduler.application.port.in;

import com.aghlmand.job_scheduler.domain.model.Job;

/** Inbound port: create a new job definition. */
public interface CreateJobUseCase {

    Job createJob(CreateJobCommand command);
}
