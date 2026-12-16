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
import java.util.regex.Pattern;

/**
 * Signs and verifies short-lived HMAC-SHA256 internal service-to-service assertions.
 * Intentionally separate from {@link InternalIdentityAssertionService} so backend services and background
 * schedulers can authenticate protected internal APIs without fabricating or overloaded end-user identities.
 */
public final class InternalServiceAssertionService {

    public static final int MIN_SECRET_BYTES = 32;
    public static final long DEFAULT_MAX_AGE_SECONDS = 60L;
    public static final long DEFAULT_MAX_CLOCK_SKEW_SECONDS = 15L;

    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final Base64.Encoder B64_ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_DECODER = Base64.getUrlDecoder();
    private static final Pattern SAFE_SERVICE_NAME_PATTERN = Pattern.compile("^[a-z0-9][a-z0-9-]{0,62}$");

    private final byte[] secretBytes;
    private final long maxAgeSeconds;
    private final long maxClockSkewSeconds;
    private final Clock clock;

    public InternalServiceAssertionService(String secret) {
        this(secret, DEFAULT_MAX_AGE_SECONDS, DEFAULT_MAX_CLOCK_SKEW_SECONDS, Clock.systemUTC());
    }

    public InternalServiceAssertionService(
            String secret,
            long maxAgeSeconds,
            long maxClockSkewSeconds,
            Clock clock
    ) {
        if (secret == null || secret.getBytes(StandardCharsets.UTF_8).length < MIN_SECRET_BYTES) {
            throw new IllegalArgumentException(
                    "Internal service signing secret must be at least " + MIN_SECRET_BYTES + " bytes"
            );
        }
        this.secretBytes = secret.getBytes(StandardCharsets.UTF_8);
        this.maxAgeSeconds = Math.max(maxAgeSeconds, 1L);
        this.maxClockSkewSeconds = Math.max(maxClockSkewSeconds, 0L);
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    public String sign(String rawServiceName, String httpMethod, String requestPath) {
        String serviceName = normalizeServiceName(rawServiceName);
        String method = normalizeMethod(httpMethod);
        String path = normalizePath(requestPath);
        long issuedAt = clock.instant().getEpochSecond();

        String signingInput = encodeField(serviceName)
                + "." + issuedAt
                + "." + encodeField(method)
                + "." + encodeField(path);

        byte[] signature = computeHmac(signingInput.getBytes(StandardCharsets.UTF_8));
        return signingInput + "." + B64_ENCODER.encodeToString(signature);
    }

    public VerifiedService verify(String assertion, String expectedMethod, String expectedPath) {
        if (assertion == null || assertion.isBlank()) {
            throw new InvalidServiceAssertionException("Internal service assertion is missing");
        }
        String[] parts = assertion.trim().split("\\.", -1);
        if (parts.length != 5) {
            throw new InvalidServiceAssertionException("Internal service assertion has invalid format");
        }

        String signingInput = parts[0] + "." + parts[1] + "." + parts[2] + "." + parts[3];
        byte[] expectedSig = computeHmac(signingInput.getBytes(StandardCharsets.UTF_8));
        byte[] providedSig;
        try {
            providedSig = B64_DECODER.decode(parts[4]);
        } catch (IllegalArgumentException ex) {
            throw new InvalidServiceAssertionException("Internal service assertion signature is malformed");
        }
        if (!MessageDigest.isEqual(expectedSig, providedSig)) {
            throw new InvalidServiceAssertionException("Internal service assertion signature verification failed");
        }

        long issuedAtSec;
        try {
            issuedAtSec = Long.parseLong(parts[1]);
        } catch (NumberFormatException ex) {
            throw new InvalidServiceAssertionException("Internal service assertion timestamp is malformed");
        }

        long nowSec = clock.instant().getEpochSecond();
        if (nowSec - issuedAtSec > maxAgeSeconds || issuedAtSec - nowSec > maxClockSkewSeconds) {
            throw new InvalidServiceAssertionException(
                    "Internal service assertion is expired or outside allowed clock skew"
            );
        }

        String serviceName;
        String method;
        String path;
        try {
            serviceName = normalizeServiceName(decodeField(parts[0]));
            method = normalizeMethod(decodeField(parts[2]));
            path = normalizePath(decodeField(parts[3]));
        } catch (IllegalArgumentException ex) {
            throw new InvalidServiceAssertionException("Internal service assertion contains invalid claims");
        }

        String reqMethod = expectedMethod != null ? expectedMethod.trim().toUpperCase(Locale.ROOT) : "";
        String reqPath = expectedPath != null ? expectedPath : "";
        if (!method.equals(reqMethod) || !path.equals(reqPath)) {
            throw new InvalidServiceAssertionException("Internal service assertion does not match request target");
        }

        return new VerifiedService(serviceName, Instant.ofEpochSecond(issuedAtSec));
    }

    public static String normalizeServiceName(String rawServiceName) {
        if (rawServiceName == null || rawServiceName.isBlank()) {
            throw new IllegalArgumentException("Service name is required");
        }
        String normalized = rawServiceName.trim().toLowerCase(Locale.ROOT);
        if (!SAFE_SERVICE_NAME_PATTERN.matcher(normalized).matches()) {
            throw new IllegalArgumentException("Service name format is invalid");
        }
        return normalized;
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
        if (rawPath.indexOf('?') >= 0 || rawPath.indexOf('#') >= 0
                || rawPath.indexOf('\r') >= 0 || rawPath.indexOf('\n') >= 0) {
            throw new IllegalArgumentException("Request path must be a clean canonical URI path");
        }
        return rawPath;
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
            throw new IllegalStateException("Unable to compute HMAC-SHA256 service assertion signature", ex);
        }
    }

    public record VerifiedService(String serviceName, Instant issuedAt) {
    }

    public static class InvalidServiceAssertionException extends RuntimeException {
        public InvalidServiceAssertionException(String message) {
            super(message);
        }
    }
}
