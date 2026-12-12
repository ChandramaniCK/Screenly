package com.screenly.user.dto.response;

/**
 * Authentication payload containing signed JWT and user profile summary.
 */
public record AuthResponse(
        String accessToken,
        String tokenType,
        long expiresInMs,
        UserProfileResponse user
) {
    public static AuthResponse bearer(String token, long expiresInMs, UserProfileResponse user) {
        return new AuthResponse(token, "Bearer", expiresInMs, user);
    }
}
