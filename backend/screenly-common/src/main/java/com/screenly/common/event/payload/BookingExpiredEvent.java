package com.screenly.common.event.payload;

import java.time.Instant;
import java.util.UUID;

/**
 * Emitted by booking-service when a booking expires without payment within the 5-minute window.
 */
public record BookingExpiredEvent(
        UUID bookingId,
        String bookingReference,
        UUID userId,
        String userEmail,
        UUID showId,
        Instant expiredAt
) {
}
