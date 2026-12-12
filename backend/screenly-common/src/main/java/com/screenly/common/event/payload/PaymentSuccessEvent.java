package com.screenly.common.event.payload;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Emitted by payment-service when simulated payment succeeds.
 */
public record PaymentSuccessEvent(
        UUID paymentId,
        UUID bookingId,
        String bookingReference,
        UUID userId,
        String userEmail,
        BigDecimal amount,
        String currency,
        String transactionReference,
        Instant paidAt
) {
}
