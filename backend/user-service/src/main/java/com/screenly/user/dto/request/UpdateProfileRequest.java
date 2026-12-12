package com.screenly.user.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * Payload for updating the authenticated user's profile fields.
 */
public record UpdateProfileRequest(
        @NotBlank(message = "Full name is required")
        @Size(min = 2, max = 120, message = "Full name must be between 2 and 120 characters")
        String fullName,

        @Pattern(regexp = "^$|^[0-9+\\-()\\s]{7,20}$", message = "Phone number format is invalid")
        String phone,

        @Size(max = 80, message = "Preferred city must not exceed 80 characters")
        String preferredCity
) {
}
