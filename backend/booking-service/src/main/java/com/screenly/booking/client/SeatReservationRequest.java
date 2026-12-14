package com.screenly.booking.client;

import java.util.List;
import java.util.UUID;

public record SeatReservationRequest(
        UUID bookingId,
        UUID showId,
        List<String> seatNumbers,
        int ttlSeconds
) {
}
