package com.screenly.user.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Externalized JWT signing configuration.
 */
@ConfigurationProperties(prefix = "screenly.jwt")
public record JwtProperties(
        String secret,
        long expirationMs
) {
}
