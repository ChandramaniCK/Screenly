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
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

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
    }
}
