package com.screenly.common.event.payload;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Emitted by seat-inventory-service when temporary 5-minute seat locks expire before payment.
 */
public record SeatsExpiredEvent(
        UUID bookingId,
        UUID showId,
        List<String> seatNumbers,
        Instant expiredAt
) {
}
