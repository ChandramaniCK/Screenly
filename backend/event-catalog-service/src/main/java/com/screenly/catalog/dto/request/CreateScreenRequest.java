package com.screenly.catalog.dto.request;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.util.UUID;

public record CreateScreenRequest(
        @NotNull(message = "Venue ID is required")
        UUID venueId,

        @NotBlank(message = "Screen name is required")
        @Size(max = 80)
        String name,

        @Min(value = 1, message = "Rows must be at least 1")
        @Max(value = 26, message = "Rows cannot exceed 26")
        int rows,

        @Min(value = 1, message = "Seats per row must be at least 1")
        @Max(value = 30, message = "Seats per row cannot exceed 30")
        int seatsPerRow,

        @NotNull
        @DecimalMin("50.00")
        BigDecimal regularPrice,

        @NotNull
        @DecimalMin("50.00")
        BigDecimal premiumPrice,

        @NotNull
        @DecimalMin("50.00")
        BigDecimal vipPrice
) {
}
