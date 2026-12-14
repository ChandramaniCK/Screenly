package com.screenly.booking.client;

import java.util.Locale;

/**
 * Reservation states recognized by Booking Service when querying Seat Inventory.
 */
public enum InventoryReservationStatus {
    RESERVED,
    RELEASED,
    EXPIRED,
    CONFIRMED,
    NOT_FOUND;

    /**
     * Parses a remote Inventory status string. Remote payloads must never return NOT_FOUND directly
     * (404 maps to NOT_FOUND); unknown or blank values fail fast.
     */
    public static InventoryReservationStatus fromRemoteStatus(String rawStatus) {
        if (rawStatus == null || rawStatus.isBlank()) {
            throw new IllegalArgumentException("Inventory reservation status must not be blank");
        }
        String normalized = rawStatus.trim().toUpperCase(Locale.ROOT);
        if ("NOT_FOUND".equals(normalized)) {
            throw new IllegalArgumentException("Unexpected remote status NOT_FOUND in 2xx payload");
        }
        return InventoryReservationStatus.valueOf(normalized);
    }
}
