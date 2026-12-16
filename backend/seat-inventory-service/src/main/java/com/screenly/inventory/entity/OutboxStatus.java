package com.screenly.inventory.entity;

/**
 * Delivery state of transactional outbox records owned by seat-inventory-service.
 */
public enum OutboxStatus {
    PENDING,
    PROCESSING,
    PUBLISHED,
    FAILED
}
