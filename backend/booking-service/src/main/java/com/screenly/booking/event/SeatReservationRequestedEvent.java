package com.screenly.booking.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Reservation command emitted only in ASYNC_EVENT mode to request temporary seat locks from seat-inventory-service.
 */
public record SeatReservationRequestedEvent(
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
