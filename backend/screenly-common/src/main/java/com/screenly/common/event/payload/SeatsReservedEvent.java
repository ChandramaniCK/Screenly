package com.screenly.common.event.payload;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Emitted by seat-inventory-service after acquiring Redis and DB locks for a booking.
 */
public record SeatsReservedEvent(
        UUID bookingId,
        String bookingReference,
        UUID userId,
        String userEmail,
        UUID showId,
        List<String> seatNumbers,
        BigDecimal totalAmount,
        String currency,
        Instant lockExpiresAt
) {
}
