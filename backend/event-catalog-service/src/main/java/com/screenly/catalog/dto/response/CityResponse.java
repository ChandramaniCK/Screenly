package com.screenly.catalog.dto.response;

import java.util.UUID;

public record CityResponse(
        UUID id,
        String name,
        String state,
        boolean active
) {
}
