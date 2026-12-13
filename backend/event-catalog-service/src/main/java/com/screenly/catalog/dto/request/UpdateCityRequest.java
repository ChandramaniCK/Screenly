package com.screenly.catalog.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record UpdateCityRequest(
        @NotBlank(message = "City name is required")
        @Size(max = 80)
        String name,

        @NotBlank(message = "State is required")
        @Size(max = 80)
        String state,

        boolean active
) {
}
