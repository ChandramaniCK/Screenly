package com.screenly.common.security;

/**
 * Shared HTTP header names and role constants propagated by the API Gateway.
 */
public final class SecurityHeaders {

    private SecurityHeaders() {
    }

    public static final String HEADER_USER_ID = "X-User-Id";
    public static final String HEADER_USER_EMAIL = "X-User-Email";
    public static final String HEADER_USER_ROLE = "X-User-Role";
    public static final String HEADER_CORRELATION_ID = "X-Correlation-Id";
    public static final String HEADER_INTERNAL_AUTH = "X-Internal-Auth";
    public static final String HEADER_INTERNAL_SERVICE_AUTH = "X-Internal-Service-Auth";
    public static final String HEADER_INTERNAL_SERVICE_NAME = "X-Internal-Service";

    public static final String ROLE_USER = "USER";
    public static final String ROLE_ADMIN = "ADMIN";
    public static final String ROLE_INTERNAL_SERVICE = "INTERNAL_SERVICE";
}
