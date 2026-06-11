package com.aghlmand.job_scheduler.adapter.in.web;

import com.aghlmand.job_scheduler.adapter.in.web.dto.CreateJobRequest;
import com.aghlmand.job_scheduler.adapter.in.web.dto.JobResponse;
import com.aghlmand.job_scheduler.application.port.in.CreateJobUseCase;
import com.aghlmand.job_scheduler.domain.model.Job;
import jakarta.validation.Valid;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

import java.net.URI;

/**
 * Job API — belongs to the {@code scheduler} runtime role; gated by
 * {@code scheduler.api.enabled} (default on). See docs/architecture.md §11.
 */
@RestController
@RequestMapping("/api/jobs")
@ConditionalOnProperty(name = "scheduler.api.enabled", matchIfMissing = true)
public class JobController {

    private final CreateJobUseCase createJobUseCase;
    private final JobWebMapper mapper;

    public JobController(CreateJobUseCase createJobUseCase, JobWebMapper mapper) {
        this.createJobUseCase = createJobUseCase;
        this.mapper = mapper;
    }

    @PostMapping
    public ResponseEntity<JobResponse> create(@Valid @RequestBody CreateJobRequest request,
                                              UriComponentsBuilder uriBuilder) {
        Job job = createJobUseCase.createJob(mapper.toCommand(request));

        URI location = uriBuilder.path("/api/jobs/{id}").buildAndExpand(job.getId()).toUri();
        return ResponseEntity.created(location).body(mapper.toResponse(job));
    }
}
