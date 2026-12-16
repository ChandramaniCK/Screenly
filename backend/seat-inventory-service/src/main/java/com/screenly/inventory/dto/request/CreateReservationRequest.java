package com.screenly.inventory.dto.request;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.UUID;

public record CreateReservationRequest(
        @NotNull(message = "bookingId is required")
        UUID bookingId,

        @NotNull(message = "showId is required")
        UUID showId,

        @NotEmpty(message = "seatNumbers must not be empty")
        @Size(max = 20, message = "Cannot reserve more than 20 seats per booking")
        List<@NotBlank(message = "seatNumber must not be blank") @Size(max = 16, message = "seatNumber exceeds max length") String> seatNumbers,

        @Min(value = 1, message = "ttlSeconds must be positive")
        @Max(value = 900, message = "ttlSeconds cannot exceed 900 seconds")
        Integer ttlSeconds
) {
}
