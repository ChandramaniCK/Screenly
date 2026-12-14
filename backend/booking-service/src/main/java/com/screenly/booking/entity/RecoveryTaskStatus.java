package com.screenly.booking.entity;

/**
 * Execution state of a durable booking recovery task.
 */
public enum RecoveryTaskStatus {
    PENDING,
    PROCESSING,
    SUCCEEDED,
    FAILED
}
