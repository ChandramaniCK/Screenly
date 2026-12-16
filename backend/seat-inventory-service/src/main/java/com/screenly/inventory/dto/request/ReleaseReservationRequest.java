package com.screenly.inventory.dto.request;

import jakarta.validation.constraints.Size;

public record ReleaseReservationRequest(
        @Size(max = 255, message = "Release reason must not exceed 255 characters")
        String reason
) {
}
