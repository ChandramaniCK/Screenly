package com.screenly.common.event.payload;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Emitted by booking-service once payment succeeds and booking transitions to CONFIRMED.
 */
public record BookingConfirmedEvent(
        UUID bookingId,
        String bookingReference,
        UUID userId,
        String userEmail,
        UUID showId,
        List<String> seatNumbers,
        BigDecimal totalAmount,
        String currency,
        String transactionReference,
        Instant confirmedAt
) {
}
