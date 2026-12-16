package com.screenly.common;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.screenly.common.dto.ApiResponse;
import com.screenly.common.dto.ErrorResponse;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.BookingCreatedEvent;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.exception.TooManyRequestsException;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.InternalServiceAssertionService;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CommonContractsTest {

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @Test
    void eventEnvelopeShouldRoundTripSerializeWithPayload() throws Exception {
        UUID bookingId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        Instant expiresAt = Instant.parse("2026-12-12T10:05:00Z");

        BookingCreatedEvent payload = new BookingCreatedEvent(
                bookingId,
                "SCR-20261212-0001",
                userId,
                "user@screenly.dev",
                showId,
                List.of("A1", "A2"),
                new BigDecimal("650.00"),
                "INR",
                expiresAt
        );

        EventEnvelope<BookingCreatedEvent> envelope = EventEnvelope.create(
                "BookingCreatedEvent",
                "corr-123",
                "booking-service",
                payload
        );

        String json = objectMapper.writeValueAsString(envelope);
        EventEnvelope<BookingCreatedEvent> deserialized = objectMapper.readValue(
                json,
                new TypeReference<EventEnvelope<BookingCreatedEvent>>() {}
        );

        assertThat(deserialized.eventId()).isEqualTo(envelope.eventId());
        assertThat(deserialized.eventType()).isEqualTo("BookingCreatedEvent");
        assertThat(deserialized.correlationId()).isEqualTo("corr-123");
        assertThat(deserialized.source()).isEqualTo("booking-service");
        assertThat(deserialized.payload().bookingId()).isEqualTo(bookingId);
        assertThat(deserialized.payload().seatNumbers()).containsExactly("A1", "A2");
        assertThat(deserialized.payload().totalAmount()).isEqualByComparingTo("650.00");
    }

    @Test
    void apiResponseAndErrorResponseShouldSerializeExpectedFields() throws Exception {
        ApiResponse<String> ok = ApiResponse.ok("done", "Success", "trace-1");
        String okJson = objectMapper.writeValueAsString(ok);
        assertThat(okJson).contains("\"success\":true", "\"traceId\":\"trace-1\"");

        ErrorResponse err = ErrorResponse.validation(
                400,
                "VALIDATION_FAILED",
                "Invalid payload",
                "/api/bookings",
                "trace-2",
                Map.of("seatNumbers", "must not be empty")
        );
        String errJson = objectMapper.writeValueAsString(err);
        assertThat(errJson).contains("\"status\":400", "\"VALIDATION_FAILED\"", "\"seatNumbers\"");
    }

    @Test
    void exceptionsAndTopicsShouldExposeExpectedContracts() {
        ResourceNotFoundException notFound = new ResourceNotFoundException("Show not found");
        ConflictException conflict = new ConflictException("SEAT_LOCKED", "Seat A1 is already locked");

        assertThat(notFound.getStatus()).isEqualTo(404);
        assertThat(notFound.getErrorCode()).isEqualTo("RESOURCE_NOT_FOUND");
        assertThat(conflict.getStatus()).isEqualTo(409);
        assertThat(conflict.getErrorCode()).isEqualTo("SEAT_LOCKED");
        assertThat(KafkaTopics.BOOKING_CREATED + KafkaTopics.DLT_SUFFIX)
                .isEqualTo("screenly.booking.created.DLT");
        assertThat(new TooManyRequestsException("ACTIVE_BOOKING_LIMIT_EXCEEDED", "Too many bookings").getStatus())
                .isEqualTo(429);
    }

    @Test
    void internalIdentityAssertionAndCorrelationUtilsShouldEnforceSignaturesExpiryAndSanitization() {
        String secret = "test-internal-assertion-secret-min-32-chars!!";
        Instant fixedNow = Instant.parse("2026-12-14T10:00:00Z");
        InternalIdentityAssertionService signer = new InternalIdentityAssertionService(
                secret, 60L, 15L, Clock.fixed(fixedNow, ZoneOffset.UTC)
        );
        UUID userId = UUID.randomUUID();
        String token = signer.sign(userId, "role_admin ", "admin@screenly.dev", "post", "/api/bookings");

        InternalIdentityAssertionService.VerifiedIdentity verified =
                signer.verify(token, "POST", "/api/bookings");
        assertThat(verified.userId()).isEqualTo(userId);
        assertThat(verified.role()).isEqualTo("ADMIN");
        assertThat(verified.email()).isEqualTo("admin@screenly.dev");

        // Wrong path / forged / expired fail cleanly
        assertThatThrownBy(() -> signer.verify(token, "POST", "/api/bookings/other"))
                .isInstanceOf(InternalIdentityAssertionService.InvalidAssertionException.class);
        assertThatThrownBy(() -> signer.verify(token + "tamper", "POST", "/api/bookings"))
                .isInstanceOf(InternalIdentityAssertionService.InvalidAssertionException.class);

        InternalIdentityAssertionService laterVerifier = new InternalIdentityAssertionService(
                secret, 60L, 15L, Clock.fixed(fixedNow.plusSeconds(61), ZoneOffset.UTC)
        );
        assertThatThrownBy(() -> laterVerifier.verify(token, "POST", "/api/bookings"))
                .isInstanceOf(InternalIdentityAssertionService.InvalidAssertionException.class);

        // Clock skew: +15s ahead accepted, +16s ahead rejected
        InternalIdentityAssertionService futureWithinSkewSigner = new InternalIdentityAssertionService(
                secret, 60L, 15L, Clock.fixed(fixedNow.plusSeconds(15), ZoneOffset.UTC)
        );
        InternalIdentityAssertionService fixedVerifier = new InternalIdentityAssertionService(
                secret, 60L, 15L, Clock.fixed(fixedNow, ZoneOffset.UTC)
        );
        String futureAllowed = futureWithinSkewSigner.sign(userId, "USER", "u@screenly.dev", "GET", "/api/bookings");
        assertThat(fixedVerifier.verify(futureAllowed, "GET", "/api/bookings").userId()).isEqualTo(userId);

        InternalIdentityAssertionService futureBeyondSkewSigner = new InternalIdentityAssertionService(
                secret, 60L, 15L, Clock.fixed(fixedNow.plusSeconds(16), ZoneOffset.UTC)
        );
        String futureRejected = futureBeyondSkewSigner.sign(userId, "USER", "u@screenly.dev", "GET", "/api/bookings");
        assertThatThrownBy(() -> fixedVerifier.verify(futureRejected, "GET", "/api/bookings"))
                .isInstanceOf(InternalIdentityAssertionService.InvalidAssertionException.class);

        // Secrets shorter than 32 bytes or null are rejected fail-closed
        assertThatThrownBy(() -> new InternalIdentityAssertionService(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InternalIdentityAssertionService("short-secret-under-32-bytes"))
                .isInstanceOf(IllegalArgumentException.class);

        // Correlation sanitization blocks CRLF and oversized values
        assertThat(CorrelationIdUtils.resolveOrGenerate("  valid-corr_123  ")).isEqualTo("valid-corr_123");
        assertThat(CorrelationIdUtils.sanitizeOrNull("bad\r\ninjected")).isNull();
        assertThat(CorrelationIdUtils.sanitizeOrNull("a".repeat(129))).isNull();
        assertThat(CorrelationIdUtils.resolveOrGenerate("bad\r\ninjected")).hasSize(36);
    }

    @Test
    void internalServiceAssertionShouldEnforceSignatureMethodPathExpiryClockSkewAndSecretLength() {
        String serviceSecret = "test-service-assertion-secret-min-32-chars!!";
        Instant fixedNow = Instant.parse("2026-12-16T10:00:00Z");
        InternalServiceAssertionService signer = new InternalServiceAssertionService(
                serviceSecret, 60L, 15L, Clock.fixed(fixedNow, ZoneOffset.UTC)
        );

        String assertion = signer.sign("booking-service", "post", "/api/inventory/reservations");
        InternalServiceAssertionService.VerifiedService verified =
                signer.verify(assertion, "POST", "/api/inventory/reservations");
        assertThat(verified.serviceName()).isEqualTo("booking-service");

        assertThatThrownBy(() -> signer.verify(assertion, "GET", "/api/inventory/reservations"))
                .isInstanceOf(InternalServiceAssertionService.InvalidServiceAssertionException.class);
        assertThatThrownBy(() -> signer.verify(assertion, "POST", "/api/inventory/reservations/other"))
                .isInstanceOf(InternalServiceAssertionService.InvalidServiceAssertionException.class);
        assertThatThrownBy(() -> signer.verify(assertion + "tamper", "POST", "/api/inventory/reservations"))
                .isInstanceOf(InternalServiceAssertionService.InvalidServiceAssertionException.class);

        InternalServiceAssertionService expiredVerifier = new InternalServiceAssertionService(
                serviceSecret, 60L, 15L, Clock.fixed(fixedNow.plusSeconds(61), ZoneOffset.UTC)
        );
        assertThatThrownBy(() -> expiredVerifier.verify(assertion, "POST", "/api/inventory/reservations"))
                .isInstanceOf(InternalServiceAssertionService.InvalidServiceAssertionException.class);

        InternalServiceAssertionService withinSkewSigner = new InternalServiceAssertionService(
                serviceSecret, 60L, 15L, Clock.fixed(fixedNow.plusSeconds(15), ZoneOffset.UTC)
        );
        String skewedAllowed = withinSkewSigner.sign("booking-service", "GET", "/api/inventory/reservations/123");
        assertThat(signer.verify(skewedAllowed, "GET", "/api/inventory/reservations/123").serviceName())
                .isEqualTo("booking-service");

        InternalServiceAssertionService beyondSkewSigner = new InternalServiceAssertionService(
                serviceSecret, 60L, 15L, Clock.fixed(fixedNow.plusSeconds(16), ZoneOffset.UTC)
        );
        String skewedRejected = beyondSkewSigner.sign("booking-service", "GET", "/api/inventory/reservations/123");
        assertThatThrownBy(() -> signer.verify(skewedRejected, "GET", "/api/inventory/reservations/123"))
                .isInstanceOf(InternalServiceAssertionService.InvalidServiceAssertionException.class);

        assertThatThrownBy(() -> new InternalServiceAssertionService(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InternalServiceAssertionService("short-secret-under-32-bytes"))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
