package com.screenly.booking.client;

/**
 * Non-exceptional outcomes of an idempotent seat release call against seat-inventory-service.
 */
public enum SeatReleaseOutcome {
    RELEASED,
    ALREADY_ABSENT
}
