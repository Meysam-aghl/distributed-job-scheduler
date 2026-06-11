package com.aghlmand.job_scheduler.adapter.in.messaging.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Wire shape of a worker's result on {@code jobs.results} (see docs/architecture.md §6):
 * <pre>{ "occurrenceId":"uuid", "jobId":"uuid", "outcome":"SUCCEEDED|FAILED", "error":"..." }</pre>
 * Raw strings; the inbound adapter validates and converts to a {@code JobResultCommand}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record JobResultMessage(String occurrenceId, String jobId, String outcome, String error) {
}
