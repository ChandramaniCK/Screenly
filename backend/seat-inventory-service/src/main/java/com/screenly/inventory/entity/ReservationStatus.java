package com.screenly.inventory.entity;

/**
 * Authoritative seat reservation lifecycle state matching Booking Service lookup contracts.
 */
public enum ReservationStatus {
    RESERVED,
    CONFIRMED,
    RELEASED,
    EXPIRED
}
