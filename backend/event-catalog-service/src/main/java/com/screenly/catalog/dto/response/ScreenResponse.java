package com.screenly.catalog.dto.response;

import java.util.UUID;

public record ScreenResponse(
        UUID id,
        UUID venueId,
        String venueName,
        String name,
        int totalSeats
) {
}
