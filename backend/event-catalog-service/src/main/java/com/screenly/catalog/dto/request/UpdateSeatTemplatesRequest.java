package com.screenly.catalog.dto.request;

import jakarta.validation.Valid;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.util.List;

public record UpdateSeatTemplatesRequest(
        @NotEmpty(message = "Seat templates must not be empty")
        @Valid
        List<SeatTemplateItem> seats
) {
    public record SeatTemplateItem(
            @NotBlank(message = "Seat number is required")
            @Size(max = 16)
            String seatNumber,

            @NotBlank(message = "Row label is required")
            @Size(max = 8)
            String rowLabel,

            @Min(value = 1, message = "Column number must be positive")
            int columnNumber,

            @NotBlank(message = "Seat tier is required")
            @Size(max = 30)
            String seatTier,

            @NotNull(message = "Default price is required")
            @DecimalMin(value = "1.00", message = "Default price must be positive")
            BigDecimal defaultPrice
    ) {
    }
}
