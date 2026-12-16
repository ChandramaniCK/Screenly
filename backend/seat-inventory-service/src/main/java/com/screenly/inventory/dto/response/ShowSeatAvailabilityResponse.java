package com.screenly.inventory.dto.response;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record ShowSeatAvailabilityResponse(
        UUID showId,
        UUID eventId,
        UUID screenId,
        Instant showStartTime,
        String status,
        int totalSeats,
        long availableSeats,
        long lockedSeats,
        long bookedSeats,
        List<SeatAvailabilityResponse> seats
) {
}
