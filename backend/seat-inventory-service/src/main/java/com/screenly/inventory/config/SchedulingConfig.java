package com.screenly.inventory.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Enables Spring scheduled background workers (outbox relay and seat expiration sweeper) unless explicitly disabled
 * for deterministic integration tests.
 */
@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "screenly.scheduling.enabled", matchIfMissing = true)
public class SchedulingConfig {
}
