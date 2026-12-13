package com.screenly.catalog.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record UpdateScreenRequest(
        @NotBlank(message = "Screen name is required")
        @Size(max = 80)
        String name
) {
}
