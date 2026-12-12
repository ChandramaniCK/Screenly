package com.screenly.catalog.dto.request;

import com.screenly.catalog.entity.EventCategory;
import com.screenly.catalog.entity.EventStatus;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

public record UpdateEventRequest(
        @NotBlank(message = "Title is required")
        @Size(max = 200)
        String title,

        @NotNull(message = "Category is required")
        EventCategory category,

        @NotBlank(message = "Description is required")
        String description,

        @NotBlank(message = "Language is required")
        @Size(max = 50)
        String language,

        @Min(10)
        @Max(600)
        int durationMinutes,

        @NotBlank
        @Size(max = 20)
        String ageRating,

        String posterUrl,

        @NotNull
        @DecimalMin("1.00")
        BigDecimal basePrice,

        @NotNull(message = "Status is required")
        EventStatus status
) {
}
