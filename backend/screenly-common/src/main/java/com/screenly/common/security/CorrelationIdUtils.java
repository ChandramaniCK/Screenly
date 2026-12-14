package com.screenly.common.security;

import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Validates and sanitizes X-Correlation-Id values to block oversized headers and CRLF log injection.
 */
public final class CorrelationIdUtils {

    public static final int MAX_LENGTH = 128;
    private static final Pattern SAFE_CORRELATION_PATTERN = Pattern.compile("^[A-Za-z0-9_-]{1,128}$");

    private CorrelationIdUtils() {
    }

    public static boolean isValid(String rawCorrelationId) {
        if (rawCorrelationId == null) {
            return false;
        }
        String trimmed = rawCorrelationId.trim();
        return SAFE_CORRELATION_PATTERN.matcher(trimmed).matches();
    }

    /**
     * Returns the trimmed value if it matches [A-Za-z0-9_-]{1,128}, otherwise generates a fresh UUID.
     */
    public static String resolveOrGenerate(String rawCorrelationId) {
        if (rawCorrelationId != null) {
            String trimmed = rawCorrelationId.trim();
            if (SAFE_CORRELATION_PATTERN.matcher(trimmed).matches()) {
                return trimmed;
            }
        }
        return UUID.randomUUID().toString();
    }

    /**
     * Returns the trimmed value if safe, otherwise null (never propagating CR/LF or invalid characters).
     */
    public static String sanitizeOrNull(String rawCorrelationId) {
        if (rawCorrelationId != null) {
            String trimmed = rawCorrelationId.trim();
            if (SAFE_CORRELATION_PATTERN.matcher(trimmed).matches()) {
                return trimmed;
            }
        }
        return null;
    }
}
