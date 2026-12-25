package com.screenly.booking.entity;

/**
 * Durable lifecycle recovery actions tracked for bookings.
 */
public enum RecoveryTaskType {
    STALE_LOCK_RECONCILE,
    SEAT_RELEASE,
    PAYMENT_CONFIRM,
    PAYMENT_RECONCILE,
    PAYMENT_REFUND
}
