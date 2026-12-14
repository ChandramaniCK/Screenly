package com.screenly.common.security;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.time.Instant;
import java.util.Base64;
import java.util.Locale;
import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Signs and verifies short-lived HMAC-SHA256 internal identity assertions propagated by API Gateway.
 * Binds userId, role, email, timestamp, HTTP method, and request path without exposing secrets in errors.
 */
public final class InternalIdentityAssertionService {

    public static final int MIN_SECRET_BYTES = 32;
    public static final int MAX_EMAIL_LENGTH = 160;
    public static final long DEFAULT_MAX_AGE_SECONDS = 60L;
    public static final long DEFAULT_MAX_CLOCK_SKEW_SECONDS = 15L;

    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final Base64.Encoder B64_ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_DECODER = Base64.getUrlDecoder();
    private static final Pattern SAFE_ROLE_PATTERN = Pattern.compile("^[A-Z0-9_]{1,32}$");

    private final byte[] secretBytes;
    private final long maxAgeSeconds;
    private final long maxClockSkewSeconds;
    private final Clock clock;

    public InternalIdentityAssertionService(String secret) {
        this(secret, DEFAULT_MAX_AGE_SECONDS, DEFAULT_MAX_CLOCK_SKEW_SECONDS, Clock.systemUTC());
    }

    public InternalIdentityAssertionService(
            String secret,
            long maxAgeSeconds,
            long maxClockSkewSeconds,
            Clock clock
    ) {
        if (secret == null || secret.getBytes(StandardCharsets.UTF_8).length < MIN_SECRET_BYTES) {
            throw new IllegalArgumentException(
                    "Internal auth signing secret must be at least " + MIN_SECRET_BYTES + " bytes"
            );
        }
        this.secretBytes = secret.getBytes(StandardCharsets.UTF_8);
        this.maxAgeSeconds = Math.max(maxAgeSeconds, 1L);
        this.maxClockSkewSeconds = Math.max(maxClockSkewSeconds, 0L);
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public String sign(UUID userId, String rawRole, String rawEmail, String httpMethod, String requestPath) {
        if (userId == null) {
            throw new IllegalArgumentException("User ID is required to sign internal identity assertion");
        }
        String role = normalizeRole(rawRole);
        String email = normalizeAndValidateEmail(rawEmail);
        String method = normalizeMethod(httpMethod);
        String path = normalizePath(requestPath);
        long issuedAt = clock.instant().getEpochSecond();

        String signingInput = encodeField(userId.toString())
                + "." + encodeField(role)
                + "." + encodeField(email)
                + "." + issuedAt
                + "." + encodeField(method)
                + "." + encodeField(path);

        byte[] signature = computeHmac(signingInput.getBytes(StandardCharsets.UTF_8));
        return signingInput + "." + B64_ENCODER.encodeToString(signature);
    }

    public VerifiedIdentity verify(String assertion, String expectedMethod, String expectedPath) {
        if (assertion == null || assertion.isBlank()) {
            throw new InvalidAssertionException("Internal identity assertion is missing");
        }
        String[] parts = assertion.trim().split("\\.", -1);
        if (parts.length != 7) {
            throw new InvalidAssertionException("Internal identity assertion has invalid format");
        }

        String signingInput = parts[0] + "." + parts[1] + "." + parts[2] + "." + parts[3] + "." + parts[4] + "." + parts[5];
        byte[] expectedSig = computeHmac(signingInput.getBytes(StandardCharsets.UTF_8));
        byte[] providedSig;
        try {
            providedSig = B64_DECODER.decode(parts[6]);
        } catch (IllegalArgumentException ex) {
            throw new InvalidAssertionException("Internal identity assertion signature is malformed");
        }
        if (!MessageDigest.isEqual(expectedSig, providedSig)) {
            throw new InvalidAssertionException("Internal identity assertion signature verification failed");
        }

        long issuedAtSec;
        try {
            issuedAtSec = Long.parseLong(parts[3]);
        } catch (NumberFormatException ex) {
            throw new InvalidAssertionException("Internal identity assertion timestamp is malformed");
        }

        long nowSec = clock.instant().getEpochSecond();
        if (nowSec - issuedAtSec > maxAgeSeconds || issuedAtSec - nowSec > maxClockSkewSeconds) {
            throw new InvalidAssertionException("Internal identity assertion is expired or outside allowed clock skew");
        }

        UUID userId;
        String role;
        String email;
        String method;
        String path;
        try {
            userId = UUID.fromString(decodeField(parts[0]));
            role = normalizeRole(decodeField(parts[1]));
            email = normalizeAndValidateEmail(decodeField(parts[2]));
            method = normalizeMethod(decodeField(parts[4]));
            path = normalizePath(decodeField(parts[5]));
        } catch (IllegalArgumentException ex) {
            throw new InvalidAssertionException("Internal identity assertion contains invalid claims");
        }

        String reqMethod = normalizeMethodSafe(expectedMethod);
        String reqPath = normalizePathSafe(expectedPath);
        if (!method.equals(reqMethod) || !path.equals(reqPath)) {
            throw new InvalidAssertionException("Internal identity assertion does not match request target");
        }

        return new VerifiedIdentity(userId, role, email, Instant.ofEpochSecond(issuedAtSec));
    }

    public static String normalizeRole(String rawRole) {
        if (rawRole == null || rawRole.isBlank()) {
            throw new IllegalArgumentException("User role is missing");
        }
        String normalized = rawRole.trim().toUpperCase(Locale.ROOT);
        if (normalized.startsWith("ROLE_")) {
            normalized = normalized.substring("ROLE_".length()).trim();
        }
        if (!SAFE_ROLE_PATTERN.matcher(normalized).matches()) {
            throw new IllegalArgumentException("User role format is invalid");
        }
        return normalized;
    }

    public static String normalizeAndValidateEmail(String rawEmail) {
        if (rawEmail == null || rawEmail.isBlank()) {
            throw new IllegalArgumentException("User email is required");
        }
        String trimmed = rawEmail.trim();
        if (trimmed.length() > MAX_EMAIL_LENGTH) {
            throw new IllegalArgumentException("User email exceeds maximum length of " + MAX_EMAIL_LENGTH);
        }
        if (trimmed.indexOf('\r') >= 0 || trimmed.indexOf('\n') >= 0 || !trimmed.contains("@")) {
            throw new IllegalArgumentException("User email format is invalid");
        }
        return trimmed;
    }

    private String normalizeMethod(String rawMethod) {
        if (rawMethod == null || rawMethod.isBlank()) {
            throw new IllegalArgumentException("HTTP method is required");
        }
        return rawMethod.trim().toUpperCase(Locale.ROOT);
    }

    private String normalizePath(String rawPath) {
        if (rawPath == null || rawPath.isBlank() || !rawPath.startsWith("/")) {
            throw new IllegalArgumentException("Request path must start with '/'");
        }
        return rawPath;
    }

    private String normalizeMethodSafe(String rawMethod) {
        return rawMethod != null ? rawMethod.trim().toUpperCase(Locale.ROOT) : "";
    }

    private String normalizePathSafe(String rawPath) {
        return rawPath != null ? rawPath : "";
    }

    private String encodeField(String value) {
        return B64_ENCODER.encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private String decodeField(String encoded) {
        return new String(B64_DECODER.decode(encoded), StandardCharsets.UTF_8);
    }

    private byte[] computeHmac(byte[] data) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secretBytes, HMAC_ALGORITHM));
            return mac.doFinal(data);
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Unable to compute HMAC-SHA256 assertion signature", ex);
        }
    }

    public record VerifiedIdentity(UUID userId, String role, String email, Instant issuedAt) {
    }

    public static class InvalidAssertionException extends RuntimeException {
        public InvalidAssertionException(String message) {
            super(message);
        }
    }
}
