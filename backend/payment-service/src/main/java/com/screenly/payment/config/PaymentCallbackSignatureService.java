package com.screenly.payment.config;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Clock;
import java.util.Base64;
import java.util.Locale;
import java.util.UUID;

/**
 * Signs and verifies HMAC-SHA256 provider callback signatures using constant-time comparison.
 * Fails closed whenever the callback secret is missing or shorter than 32 bytes.
 */
@Component
public class PaymentCallbackSignatureService {

    public static final int MIN_SECRET_BYTES = 32;
    public static final long DEFAULT_MAX_CLOCK_SKEW_SECONDS = 15L;

    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final Base64.Encoder B64_ENCODER = Base64.getUrlEncoder().withoutPadding();
    private static final Base64.Decoder B64_DECODER = Base64.getUrlDecoder();

    private final byte[] secretBytes;
    private final long maxAgeSeconds;
    private final boolean allowLegacyV1;
    private final Clock clock;

    @Autowired
    public PaymentCallbackSignatureService(
            @Value("${screenly.payment.callback-secret:}") String secret,
            @Value("${screenly.payment.callback-max-age-seconds:300}") long maxAgeSeconds,
            @Value("${screenly.payment.callback-enabled:true}") boolean callbacksEnabled,
            @Value("${screenly.payment.callback-allow-legacy-v1:true}") boolean allowLegacyV1
    ) {
        this(secret, maxAgeSeconds, Clock.systemUTC(), allowLegacyV1);
        if (callbacksEnabled && this.secretBytes == null) {
            throw new IllegalStateException(
                    "SCREENLY_PAYMENT_CALLBACK_SECRET must be configured with at least "
                            + MIN_SECRET_BYTES + " bytes when payment callbacks are enabled"
            );
        }
    }

    public PaymentCallbackSignatureService(String secret, long maxAgeSeconds, Clock clock) {
        this(secret, maxAgeSeconds, clock, true);
    }

    public PaymentCallbackSignatureService(String secret, long maxAgeSeconds, Clock clock, boolean allowLegacyV1) {
        if (secret != null && !secret.isBlank()) {
            byte[] bytes = secret.getBytes(StandardCharsets.UTF_8);
            this.secretBytes = bytes.length >= MIN_SECRET_BYTES ? bytes : null;
        } else {
            this.secretBytes = null;
        }
        this.maxAgeSeconds = Math.max(maxAgeSeconds, 1L);
        this.allowLegacyV1 = allowLegacyV1;
        this.clock = clock;
    }

    /**
     * Produces an unambiguous v2 HMAC-SHA256 signature with Base64url-encoded fields.
     */
    public String sign(
            String callbackId,
            String providerPaymentId,
            UUID bookingId,
            String status,
            BigDecimal amount,
            String currency,
            long timestampEpochSec
    ) {
        if (secretBytes == null) {
            throw new IllegalStateException("Payment callback secret must be configured with at least 32 bytes");
        }
        String canonical = buildCanonicalPayloadV2(
                callbackId, providerPaymentId, bookingId, status, amount, currency, timestampEpochSec
        );
        return B64_ENCODER.encodeToString(computeHmac(canonical.getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Legacy v1 signature helper retained strictly for migration compatibility tests.
     */
    public String signLegacyV1(
            String callbackId,
            String providerPaymentId,
            UUID bookingId,
            String status,
            BigDecimal amount,
            String currency,
            long timestampEpochSec
    ) {
        if (secretBytes == null) {
            throw new IllegalStateException("Payment callback secret must be configured with at least 32 bytes");
        }
        String canonical = buildCanonicalPayloadLegacyV1(
                callbackId, providerPaymentId, bookingId, status, amount, currency, timestampEpochSec
        );
        return B64_ENCODER.encodeToString(computeHmac(canonical.getBytes(StandardCharsets.UTF_8)));
    }

    public void verify(
            String signature,
            String rawTimestamp,
            String callbackId,
            String providerPaymentId,
            UUID bookingId,
            String status,
            BigDecimal amount,
            String currency
    ) {
        if (secretBytes == null) {
            throw new InvalidCallbackSignatureException("Payment callback verification is not configured");
        }
        if (signature == null || signature.isBlank() || rawTimestamp == null || rawTimestamp.isBlank()) {
            throw new InvalidCallbackSignatureException("Missing payment callback signature or timestamp");
        }
        long timestampSec;
        try {
            timestampSec = Long.parseLong(rawTimestamp.trim());
        } catch (NumberFormatException ex) {
            throw new InvalidCallbackSignatureException("Malformed payment callback timestamp");
        }

        long nowSec = clock.instant().getEpochSecond();
        if (nowSec - timestampSec > maxAgeSeconds || timestampSec - nowSec > DEFAULT_MAX_CLOCK_SKEW_SECONDS) {
            throw new InvalidCallbackSignatureException("Payment callback signature is expired or outside clock skew");
        }

        byte[] providedSig;
        try {
            providedSig = B64_DECODER.decode(signature.trim());
        } catch (IllegalArgumentException ex) {
            throw new InvalidCallbackSignatureException("Malformed payment callback signature encoding");
        }

        String canonicalV2 = buildCanonicalPayloadV2(
                callbackId, providerPaymentId, bookingId, status, amount, currency, timestampSec
        );
        byte[] expectedV2 = computeHmac(canonicalV2.getBytes(StandardCharsets.UTF_8));
        if (MessageDigest.isEqual(expectedV2, providedSig)) {
            return;
        }

        if (allowLegacyV1 && isSafeForLegacyV1(callbackId) && isSafeForLegacyV1(providerPaymentId)) {
            String canonicalV1 = buildCanonicalPayloadLegacyV1(
                    callbackId, providerPaymentId, bookingId, status, amount, currency, timestampSec
            );
            byte[] expectedV1 = computeHmac(canonicalV1.getBytes(StandardCharsets.UTF_8));
            if (MessageDigest.isEqual(expectedV1, providedSig)) {
                return;
            }
        }

        throw new InvalidCallbackSignatureException("Payment callback signature verification failed");
    }

    private String buildCanonicalPayloadV2(
            String callbackId,
            String providerPaymentId,
            UUID bookingId,
            String status,
            BigDecimal amount,
            String currency,
            long timestampEpochSec
    ) {
        String safeCallbackId = callbackId != null ? callbackId.trim() : "";
        String safeProviderPayId = providerPaymentId != null ? providerPaymentId.trim() : "";
        String safeBookingId = bookingId != null ? bookingId.toString() : "";
        String safeStatus = status != null ? status.trim().toUpperCase(Locale.ROOT) : "";
        String safeAmount = amount != null ? amount.stripTrailingZeros().toPlainString() : "";
        String safeCurrency = currency != null ? currency.trim().toUpperCase(Locale.ROOT) : "";
        return "v2." + timestampEpochSec
                + "." + encodeField(safeCallbackId)
                + "." + encodeField(safeProviderPayId)
                + "." + encodeField(safeBookingId)
                + "." + encodeField(safeStatus)
                + "." + encodeField(safeAmount)
                + "." + encodeField(safeCurrency);
    }

    private String buildCanonicalPayloadLegacyV1(
            String callbackId,
            String providerPaymentId,
            UUID bookingId,
            String status,
            BigDecimal amount,
            String currency,
            long timestampEpochSec
    ) {
        String safeCallbackId = callbackId != null ? callbackId.trim() : "";
        String safeProviderPayId = providerPaymentId != null ? providerPaymentId.trim() : "";
        String safeBookingId = bookingId != null ? bookingId.toString() : "";
        String safeStatus = status != null ? status.trim().toUpperCase(Locale.ROOT) : "";
        String safeAmount = amount != null ? amount.stripTrailingZeros().toPlainString() : "";
        String safeCurrency = currency != null ? currency.trim().toUpperCase(Locale.ROOT) : "";
        return timestampEpochSec + "." + safeCallbackId + "." + safeProviderPayId + "."
                + safeBookingId + "." + safeStatus + "." + safeAmount + "." + safeCurrency;
    }

    private boolean isSafeForLegacyV1(String value) {
        if (value == null) {
            return true;
        }
        String trimmed = value.trim();
        return trimmed.indexOf('.') < 0 && trimmed.indexOf('\r') < 0 && trimmed.indexOf('\n') < 0;
    }

    private String encodeField(String value) {
        return B64_ENCODER.encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private byte[] computeHmac(byte[] data) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(new SecretKeySpec(secretBytes, HMAC_ALGORITHM));
            return mac.doFinal(data);
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Unable to compute payment callback HMAC signature", ex);
        }
    }

    public static class InvalidCallbackSignatureException extends RuntimeException {
        public InvalidCallbackSignatureException(String message) {
            super(message);
        }
    }
}
