package com.screenly.payment.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.BookingCancelledEvent;
import com.screenly.common.event.payload.BookingCreatedEvent;
import com.screenly.common.event.payload.BookingExpiredEvent;
import com.screenly.common.event.payload.SeatsExpiredEvent;
import com.screenly.payment.client.PaymentGatewayProvider;
import com.screenly.payment.service.impl.PaymentTransactionService;
import com.screenly.payment.service.impl.RefundExecutor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.UUID;

/**
 * Idempotent Kafka consumer ingesting BookingCreatedEvent (authoritative expectation source)
 * and terminal BookingCancelledEvent / BookingExpiredEvent / SeatsExpiredEvent lifecycle events.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentBookingConsumer {

    private final ObjectMapper objectMapper;
    private final PaymentTransactionService transactionService;
    private final PaymentGatewayProvider paymentGatewayProvider;
    private final RefundExecutor refundExecutor;

    @KafkaListener(
            topics = KafkaTopics.BOOKING_CREATED,
            groupId = "${spring.kafka.consumer.group-id:payment-group}"
    )
    public void onBookingCreated(String rawMessage) {
        EventEnvelope<BookingCreatedEvent> envelope = parseEnvelope(rawMessage, new TypeReference<>() {});
        transactionService.applyBookingCreatedEvent(
                envelope.eventId(),
                envelope.eventType(),
                envelope.payload()
        );
    }

    @KafkaListener(
            topics = KafkaTopics.BOOKING_CANCELLED,
            groupId = "${spring.kafka.consumer.group-id:payment-group}"
    )
    public void onBookingCancelled(String rawMessage) {
        EventEnvelope<BookingCancelledEvent> envelope = parseEnvelope(rawMessage, new TypeReference<>() {});
        Optional<UUID> refundId = transactionService.applyBookingCancelledEvent(
                envelope.eventId(),
                envelope.eventType(),
                envelope.payload(),
                paymentGatewayProvider.providerName()
        );
        refundId.ifPresent(id -> refundExecutor.executeImmediateRefund(id, envelope.correlationId()));
    }

    @KafkaListener(
            topics = KafkaTopics.BOOKING_EXPIRED,
            groupId = "${spring.kafka.consumer.group-id:payment-group}"
    )
    public void onBookingExpired(String rawMessage) {
        EventEnvelope<BookingExpiredEvent> envelope = parseEnvelope(rawMessage, new TypeReference<>() {});
        Optional<UUID> refundId = transactionService.applyBookingExpiredEvent(
                envelope.eventId(),
                envelope.eventType(),
                envelope.payload(),
                paymentGatewayProvider.providerName()
        );
        refundId.ifPresent(id -> refundExecutor.executeImmediateRefund(id, envelope.correlationId()));
    }

    @KafkaListener(
            topics = KafkaTopics.SEATS_EXPIRED,
            groupId = "${spring.kafka.consumer.group-id:payment-group}"
    )
    public void onSeatsExpired(String rawMessage) {
        EventEnvelope<SeatsExpiredEvent> envelope = parseEnvelope(rawMessage, new TypeReference<>() {});
        Optional<UUID> refundId = transactionService.applySeatsExpiredEvent(
                envelope.eventId(),
                envelope.eventType(),
                envelope.payload(),
                paymentGatewayProvider.providerName()
        );
        refundId.ifPresent(id -> refundExecutor.executeImmediateRefund(id, envelope.correlationId()));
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
}
