package com.screenly.booking.entity;

/**
 * Lifecycle states of a distributed Screenly booking transaction.
 */
public enum BookingStatus {
    PENDING_SEAT_LOCK,
    AWAITING_PAYMENT,
    CONFIRMING_PAYMENT,
    CONFIRMED,
    CANCELLED,
    FAILED,
    EXPIRED
}
