package com.screenly.payment.dto.response;

import com.screenly.payment.entity.PaymentMethod;
import com.screenly.payment.entity.PaymentStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PaymentResponse(
        UUID id,
        UUID bookingId,
        String bookingReference,
        UUID userId,
        UUID showId,
        BigDecimal amount,
        String currency,
        PaymentMethod paymentMethod,
        String providerName,
        String providerPaymentId,
        String transactionReference,
        PaymentStatus status,
        String failureReason,
        RefundResponse refund,
        Instant paidAt,
        Instant failedAt,
        Instant createdAt,
        Instant updatedAt
) {
}
