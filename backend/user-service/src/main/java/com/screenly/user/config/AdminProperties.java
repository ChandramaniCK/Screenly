package com.screenly.user.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties for seeding the default development admin account.
 */
@ConfigurationProperties(prefix = "screenly.admin")
public record AdminProperties(
        boolean seedEnabled,
        String email,
        String password,
        String fullName
) {
}
