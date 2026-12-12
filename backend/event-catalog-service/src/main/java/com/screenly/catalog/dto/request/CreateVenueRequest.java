package com.screenly.catalog.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.UUID;

public record CreateVenueRequest(
        @NotNull(message = "City ID is required")
        UUID cityId,

        @NotBlank(message = "Venue name is required")
        @Size(max = 150)
        String name,

        @NotBlank(message = "Address is required")
        String address
) {
}
