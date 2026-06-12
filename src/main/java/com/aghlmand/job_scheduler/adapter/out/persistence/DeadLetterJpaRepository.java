package com.aghlmand.job_scheduler.adapter.out.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

interface DeadLetterJpaRepository extends JpaRepository<DeadLetterJpaEntity, UUID> {
}
