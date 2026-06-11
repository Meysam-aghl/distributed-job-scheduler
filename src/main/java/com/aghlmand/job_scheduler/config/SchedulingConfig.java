package com.aghlmand.job_scheduler.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Enables the {@code @Scheduled} drivers (poller, and later the relay / recovery sweep). */
@Configuration
@EnableScheduling
public class SchedulingConfig {
}
