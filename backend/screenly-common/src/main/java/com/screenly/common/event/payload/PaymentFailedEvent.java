package com.screenly.common.event.payload;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Emitted by payment-service when payment fails or is declined, triggering seat release compensation.
 */
public record PaymentFailedEvent(
        UUID paymentId,
        UUID bookingId,
        String bookingReference,
        UUID userId,
        String userEmail,
        BigDecimal amount,
        String currency,
        String failureReason,
        Instant failedAt
) {
}
