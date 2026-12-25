package com.screenly.payment.dto.response;

import com.screenly.payment.entity.PaymentExpectationStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record PaymentStatusSummaryResponse(
        UUID bookingId,
        String bookingReference,
        UUID userId,
        UUID showId,
        List<String> seatNumbers,
        BigDecimal expectedAmount,
        String currency,
        Instant expiresAt,
        PaymentExpectationStatus expectationStatus,
        String terminalReason,
        Instant terminalAt,
        PaymentResponse payment
) {
}
