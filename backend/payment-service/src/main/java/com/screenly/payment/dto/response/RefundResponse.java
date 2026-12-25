package com.screenly.payment.dto.response;

import com.screenly.payment.entity.RefundStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record RefundResponse(
        UUID id,
        UUID paymentId,
        UUID bookingId,
        BigDecimal amount,
        String currency,
        RefundStatus status,
        String reason,
        String providerRefundId,
        String refundReference,
        int retryCount,
        String lastError,
        Instant refundedAt,
        Instant createdAt,
        Instant updatedAt
) {
}
