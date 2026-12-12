package com.screenly.common.event.payload;

import java.util.List;
import java.util.UUID;

/**
 * Emitted by seat-inventory-service when one or more requested seats cannot be locked.
 */
public record SeatsReservationFailedEvent(
        UUID bookingId,
        String bookingReference,
        UUID showId,
        List<String> requestedSeats,
        List<String> conflictingSeats,
        String reason
) {
}
