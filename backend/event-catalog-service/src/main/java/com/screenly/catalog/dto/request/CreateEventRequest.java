package com.screenly.catalog.dto.request;

import com.screenly.catalog.entity.EventCategory;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

public record CreateEventRequest(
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

        @Min(value = 10, message = "Duration must be at least 10 minutes")
        @Max(value = 600, message = "Duration cannot exceed 600 minutes")
        int durationMinutes,

        @NotBlank(message = "Age rating is required")
        @Size(max = 20)
        String ageRating,

        String posterUrl,

        @NotNull(message = "Base price is required")
        @DecimalMin(value = "1.00", message = "Base price must be positive")
        BigDecimal basePrice
) {
}
