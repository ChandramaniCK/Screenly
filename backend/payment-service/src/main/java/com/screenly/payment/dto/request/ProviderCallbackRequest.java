package com.screenly.payment.dto.request;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record ProviderCallbackRequest(
        @NotBlank(message = "callbackId is required")
        @Size(max = 128, message = "callbackId must not exceed 128 characters")
        String callbackId,

        @NotBlank(message = "providerPaymentId is required")
        @Size(max = 128, message = "providerPaymentId must not exceed 128 characters")
        String providerPaymentId,

        @NotNull(message = "bookingId is required")
        UUID bookingId,

        @NotBlank(message = "status is required")
        @Size(max = 20, message = "status must not exceed 20 characters")
        String status,

        @Size(max = 64, message = "transactionReference must not exceed 64 characters")
        String transactionReference,

        @NotNull(message = "amount is required")
        @DecimalMin(value = "0.01", message = "amount must be greater than zero")
        @Digits(integer = 8, fraction = 2, message = "amount format is invalid")
        BigDecimal amount,

        @NotBlank(message = "currency is required")
        @Size(max = 10, message = "currency must not exceed 10 characters")
        String currency,

        @Size(max = 255, message = "failureReason must not exceed 255 characters")
        String failureReason,

        Instant occurredAt
) {
}
