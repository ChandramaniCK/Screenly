package com.screenly.inventory.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Inbound Kafka event payload matching booking-service's SeatReservationRequestedEvent contract.
 */
public record SeatReservationRequestedPayload(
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
