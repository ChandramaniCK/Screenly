package com.screenly.booking.repository;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Lightweight projection for batch-loading seat DTO fields across a page of bookings without N+1 queries.
 */
public record BookingSeatProjection(
        UUID bookingId,
        UUID seatId,
        String seatNumber,
        String seatTier,
        BigDecimal price
) {
}
