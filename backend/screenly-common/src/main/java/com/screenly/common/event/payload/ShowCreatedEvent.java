package com.screenly.common.event.payload;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Emitted by event-catalog-service when an admin schedules a new show.
 * Consumed by seat-inventory-service to materialize show_seats rows.
 */
public record ShowCreatedEvent(
        UUID showId,
        UUID eventId,
        String eventTitle,
        String category,
        UUID venueId,
        String venueName,
        String city,
        UUID screenId,
        String screenName,
        Instant startTime,
        List<SeatDefinition> seats
) {
    public record SeatDefinition(
            String seatNumber,
            String rowLabel,
            int columnNumber,
            String seatTier,
            BigDecimal price
    ) {
    }
}
