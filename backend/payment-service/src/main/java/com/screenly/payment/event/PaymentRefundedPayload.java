package com.screenly.payment.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Emitted by payment-service when an automatic or requested refund completes with the payment provider.
 */
public record PaymentRefundedPayload(
        UUID refundId,
        UUID paymentId,
        UUID bookingId,
        String bookingReference,
        UUID userId,
        String userEmail,
        BigDecimal amount,
        String currency,
        String refundReference,
        String reason,
        Instant refundedAt
) {
}
