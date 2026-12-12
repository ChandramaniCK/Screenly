package com.screenly.catalog.dto.response;

import com.screenly.catalog.entity.EventCategory;
import com.screenly.catalog.entity.EventStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record EventResponse(
        UUID id,
        String title,
        EventCategory category,
        String description,
        String language,
        int durationMinutes,
        String ageRating,
        String posterUrl,
        BigDecimal basePrice,
        EventStatus status,
        Instant createdAt,
        Instant updatedAt
) {
}
