package com.screenly.payment.dto.request;

import com.screenly.payment.entity.PaymentMethod;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.util.UUID;

public record InitiatePaymentRequest(
        @NotNull(message = "bookingId is required")
        UUID bookingId,

        @NotNull(message = "paymentMethod is required")
        PaymentMethod paymentMethod,

        @DecimalMin(value = "0.01", message = "amount must be greater than zero")
        @Digits(integer = 8, fraction = 2, message = "amount format is invalid")
        BigDecimal amount,

        @Size(max = 10, message = "currency must not exceed 10 characters")
        String currency,

        @Size(max = 32, message = "simulationScenario must not exceed 32 characters")
        String simulationScenario
) {
}
