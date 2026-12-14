package com.screenly.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration for Gateway-signed internal identity assertions forwarded to downstream services.
 */
@ConfigurationProperties(prefix = "screenly.internal-auth")
public record InternalAuthProperties(String secret, long maxAgeSeconds) {
}
