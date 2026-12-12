package com.screenly.catalog.dto.request;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Future;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record CreateShowRequest(
        @NotNull(message = "Event ID is required")
        UUID eventId,

        @NotNull(message = "Screen ID is required")
        UUID screenId,

        @NotNull(message = "Start time is required")
        @Future(message = "Show start time must be in the future")
        Instant startTime,

        @DecimalMin(value = "0.50", message = "Price multiplier must be at least 0.50")
        BigDecimal priceMultiplier
) {
}
