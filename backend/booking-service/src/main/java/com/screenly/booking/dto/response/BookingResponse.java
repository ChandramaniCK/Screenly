package com.screenly.booking.dto.response;

import com.screenly.booking.entity.BookingStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record BookingResponse(
        UUID id,
        String bookingReference,
        UUID userId,
        String userEmail,
        UUID showId,
        UUID eventId,
        String eventTitle,
        String venueName,
        String screenName,
        Instant showStartTime,
        BigDecimal totalAmount,
        String currency,
        BookingStatus status,
        String failureReason,
        String transactionReference,
        Instant expiresAt,
        Instant confirmedAt,
        Instant cancelledAt,
        Instant createdAt,
        Instant updatedAt,
        List<BookingSeatResponse> seats
) {
}
