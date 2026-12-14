package com.screenly.booking.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.UUID;

/**
 * Request payload to initiate a booking. Seat prices and totals are always resolved server-side.
 */
public record CreateBookingRequest(
        @NotNull(message = "Show ID is required")
        UUID showId,

        @NotEmpty(message = "At least one seat must be selected")
        @Size(max = 10, message = "A single booking cannot exceed 10 seats")
        List<@NotBlank(message = "Seat number must not be blank") @Size(max = 16) String> seatNumbers
) {
}
