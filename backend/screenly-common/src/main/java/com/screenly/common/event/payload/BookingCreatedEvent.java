package com.screenly.common.event.payload;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Emitted by booking-service when a user initiates a booking request.
 */
public record BookingCreatedEvent(
        UUID bookingId,
        String bookingReference,
        UUID userId,
        String userEmail,
        UUID showId,
        List<String> seatNumbers,
        BigDecimal totalAmount,
        String currency,
        Instant expiresAt
) {
}
