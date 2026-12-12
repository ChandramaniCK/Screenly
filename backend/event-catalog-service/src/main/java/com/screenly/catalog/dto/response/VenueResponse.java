package com.screenly.catalog.dto.response;

import java.util.UUID;

public record VenueResponse(
        UUID id,
        UUID cityId,
        String cityName,
        String name,
        String address
) {
}
