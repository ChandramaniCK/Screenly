package com.screenly.booking.client;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Result of looking up a booking's seat reservation state in seat-inventory-service.
 */
public record SeatReservationLookupResult(
        UUID bookingId,
        UUID showId,
        InventoryReservationStatus status,
        List<String> reservedSeats,
        Instant lockExpiresAt
) {

    public static SeatReservationLookupResult notFound(UUID bookingId) {
        return new SeatReservationLookupResult(
                bookingId,
                null,
                InventoryReservationStatus.NOT_FOUND,
                List.of(),
                null
        );
    }

    public boolean isFound() {
        return status != InventoryReservationStatus.NOT_FOUND;
    }
}
