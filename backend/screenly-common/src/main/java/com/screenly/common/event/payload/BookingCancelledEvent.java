package com.screenly.common.event.payload;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Emitted by booking-service when a booking is cancelled by user or due to payment failure.
 */
public record BookingCancelledEvent(
        UUID bookingId,
        String bookingReference,
        UUID userId,
        String userEmail,
        UUID showId,
        List<String> seatNumbers,
        String reason,
        Instant cancelledAt
) {
}
