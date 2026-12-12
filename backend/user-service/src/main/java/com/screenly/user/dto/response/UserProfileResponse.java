package com.screenly.user.dto.response;

import com.screenly.user.entity.UserRole;

import java.time.Instant;
import java.util.UUID;

/**
 * Public user profile representation (never exposes password hash).
 */
public record UserProfileResponse(
        UUID id,
        String fullName,
        String email,
        String phone,
        UserRole role,
        String preferredCity,
        boolean active,
        Instant createdAt,
        Instant updatedAt
) {
}
