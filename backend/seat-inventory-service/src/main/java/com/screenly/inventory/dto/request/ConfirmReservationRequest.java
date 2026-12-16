package com.screenly.inventory.dto.request;

import jakarta.validation.constraints.Size;

public record ConfirmReservationRequest(
        @Size(max = 64, message = "Transaction reference must not exceed 64 characters")
        String transactionReference
) {
}
