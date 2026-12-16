package com.screenly.inventory.entity;

/**
 * Authoritative PostgreSQL availability state for an individual show seat.
 */
public enum SeatStatus {
    AVAILABLE,
    LOCKED,
    BOOKED
}
