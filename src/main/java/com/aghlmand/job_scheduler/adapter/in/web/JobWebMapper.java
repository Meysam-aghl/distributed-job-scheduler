package com.aghlmand.job_scheduler.adapter.in.web;

import com.aghlmand.job_scheduler.adapter.in.web.dto.CreateJobRequest;
import com.aghlmand.job_scheduler.adapter.in.web.dto.JobResponse;
import com.aghlmand.job_scheduler.application.port.in.CreateJobCommand;
import com.aghlmand.job_scheduler.domain.model.Job;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

/** Maps between web DTOs and application/domain types. */
@Component
public class JobWebMapper {


    public CreateJobCommand toCommand(CreateJobRequest request) {
        return new CreateJobCommand(
                request.name(),
                request.jobType(),
                request.payload().toString(),   // store opaque JSON as raw text
                request.maxAttempts(),
                request.backoffBaseMs(),
                request.backoffMaxMs(),
                request.firstRunAt());
    }

    public JobResponse toResponse(Job job) {
        return new JobResponse(
                job.getId(),
                job.getName(),
                job.getJobType(),
                job.getPayload(),
                job.getStatus(),
                job.getMaxAttempts(),
                job.getBackoffBaseMs(),
                job.getBackoffMaxMs(),
                job.getNextRunAt(),
                job.getScheduledFor(),
                job.getCreatedAt());
    }


}
