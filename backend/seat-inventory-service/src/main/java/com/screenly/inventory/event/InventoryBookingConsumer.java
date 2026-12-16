package com.screenly.inventory.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.BookingCancelledEvent;
import com.screenly.common.event.payload.BookingExpiredEvent;
import com.screenly.common.event.payload.PaymentFailedEvent;
import com.screenly.inventory.service.SeatReservationService;
import com.screenly.inventory.service.impl.RedisSeatLockService;
import com.screenly.inventory.service.impl.SeatReservationTransactionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * Idempotent Kafka consumers handling asynchronous seat reservation requests and lifecycle release events.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryBookingConsumer {

    private final ObjectMapper objectMapper;
    private final SeatReservationService seatReservationService;
    private final SeatReservationTransactionService transactionService;
    private final RedisSeatLockService redisSeatLockService;

    @KafkaListener(
            topics = KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC,
            groupId = "${spring.kafka.consumer.group-id:inventory-group}"
    )
    public void onSeatReservationRequested(String rawMessage) {
        EventEnvelope<SeatReservationRequestedPayload> envelope = parseEnvelope(rawMessage, new TypeReference<>() {});
        seatReservationService.reserveSeatsFromEvent(envelope);
    }

    @KafkaListener(
            topics = KafkaTopics.BOOKING_CANCELLED,
            groupId = "${spring.kafka.consumer.group-id:inventory-group}"
    )
    public void onBookingCancelled(String rawMessage) {
        EventEnvelope<BookingCancelledEvent> envelope = parseEnvelope(rawMessage, new TypeReference<>() {});
        BookingCancelledEvent payload = envelope.payload();
        if (payload.bookingId() == null) {
            throw new IllegalArgumentException("BookingCancelledEvent is missing bookingId");
        }
        String eventType = resolveEventType(envelope.eventType(), "BookingCancelledEvent");
        Optional<SeatReservationTransactionService.ReleaseTxResult> result =
                transactionService.processLifecycleReleaseEvent(
                        envelope.eventId(),
                        eventType,
                        payload.bookingId(),
                        payload.showId(),
                        payload.reason() != null ? payload.reason() : "Booking cancelled",
                        false
                );
        result.ifPresent(r -> redisSeatLockService.releaseLocksIfOwned(r.showId(), r.seatNumbers(), payload.bookingId()));
    }

    @KafkaListener(
            topics = KafkaTopics.BOOKING_EXPIRED,
            groupId = "${spring.kafka.consumer.group-id:inventory-group}"
    )
    public void onBookingExpired(String rawMessage) {
        EventEnvelope<BookingExpiredEvent> envelope = parseEnvelope(rawMessage, new TypeReference<>() {});
        BookingExpiredEvent payload = envelope.payload();
        if (payload.bookingId() == null) {
            throw new IllegalArgumentException("BookingExpiredEvent is missing bookingId");
        }
        String eventType = resolveEventType(envelope.eventType(), "BookingExpiredEvent");
        Optional<SeatReservationTransactionService.ReleaseTxResult> result =
                transactionService.processLifecycleReleaseEvent(
                        envelope.eventId(),
                        eventType,
                        payload.bookingId(),
                        payload.showId(),
                        "Booking expired",
                        true
                );
        result.ifPresent(r -> redisSeatLockService.releaseLocksIfOwned(r.showId(), r.seatNumbers(), payload.bookingId()));
    }

    @KafkaListener(
            topics = KafkaTopics.PAYMENT_FAILED,
            groupId = "${spring.kafka.consumer.group-id:inventory-group}"
    )
    public void onPaymentFailed(String rawMessage) {
        EventEnvelope<PaymentFailedEvent> envelope = parseEnvelope(rawMessage, new TypeReference<>() {});
        PaymentFailedEvent payload = envelope.payload();
        if (payload.bookingId() == null) {
            throw new IllegalArgumentException("PaymentFailedEvent is missing bookingId");
        }
        String eventType = resolveEventType(envelope.eventType(), "PaymentFailedEvent");
        Optional<SeatReservationTransactionService.ReleaseTxResult> result =
                transactionService.processLifecycleReleaseEvent(
                        envelope.eventId(),
                        eventType,
                        payload.bookingId(),
                        null,
                        payload.failureReason() != null ? payload.failureReason() : "Payment failed",
                        false
                );
        result.ifPresent(r -> redisSeatLockService.releaseLocksIfOwned(r.showId(), r.seatNumbers(), payload.bookingId()));
    }

    private <T> EventEnvelope<T> parseEnvelope(String rawMessage, TypeReference<EventEnvelope<T>> typeRef) {
        if (rawMessage == null || rawMessage.isBlank()) {
            throw new IllegalArgumentException("Kafka message payload must not be blank");
        }
        try {
            EventEnvelope<T> envelope = objectMapper.readValue(rawMessage, typeRef);
            if (envelope == null || envelope.eventId() == null || envelope.payload() == null) {
                throw new IllegalArgumentException("Kafka EventEnvelope is missing eventId or payload");
            }
            return envelope;
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Malformed Kafka event JSON payload", ex);
        }
    }

    private String resolveEventType(String rawEventType, String fallback) {
        return (rawEventType != null && !rawEventType.isBlank()) ? rawEventType : fallback;
    }
}
