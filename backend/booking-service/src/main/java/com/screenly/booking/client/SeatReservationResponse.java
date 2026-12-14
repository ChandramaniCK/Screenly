package com.screenly.booking.client;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record SeatReservationResponse(
        UUID bookingId,
        UUID showId,
        String status,
        List<String> reservedSeats,
        Instant lockExpiresAt
) {
}
