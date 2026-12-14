package com.screenly.booking.entity;

/**
 * Reservation coordination strategy active when a booking was created.
 */
public enum ReservationMode {
    SYNC_HTTP,
    ASYNC_EVENT
}
