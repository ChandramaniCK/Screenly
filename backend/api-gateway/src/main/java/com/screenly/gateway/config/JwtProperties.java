package com.screenly.gateway.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * JWT verification configuration for API Gateway.
 */
@ConfigurationProperties(prefix = "screenly.jwt")
public record JwtProperties(String secret) {
}
