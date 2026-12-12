package com.screenly.catalog.dto.response;

import com.screenly.catalog.entity.ShowStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

public record ShowResponse(
        UUID id,
        UUID eventId,
        String eventTitle,
        String category,
        UUID venueId,
        String venueName,
        String venueAddress,
        String city,
        UUID screenId,
        String screenName,
        LocalDate showDate,
        Instant startTime,
        Instant endTime,
        BigDecimal priceMultiplier,
        BigDecimal basePrice,
        ShowStatus status
) {
}
