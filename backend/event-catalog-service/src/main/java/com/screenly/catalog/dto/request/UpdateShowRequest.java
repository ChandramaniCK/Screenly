package com.screenly.catalog.dto.request;

import com.screenly.catalog.entity.ShowStatus;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Future;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;
import java.time.Instant;

public record UpdateShowRequest(
        @NotNull(message = "Start time is required")
        @Future(message = "Show start time must be in the future")
        Instant startTime,

        @NotNull(message = "Price multiplier is required")
        @DecimalMin(value = "0.50", message = "Price multiplier must be at least 0.50")
        BigDecimal priceMultiplier,

        @NotNull(message = "Show status is required")
        ShowStatus status
) {
}
