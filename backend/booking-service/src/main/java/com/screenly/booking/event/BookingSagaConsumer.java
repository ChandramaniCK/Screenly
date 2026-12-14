package com.screenly.booking.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.booking.repository.ProcessedEventRepository;
import com.screenly.booking.service.impl.BookingTransactionService;
import com.screenly.booking.service.impl.SeatReleaseExecutor;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.SeatsExpiredEvent;
import com.screenly.common.event.payload.SeatsReservationFailedEvent;
import com.screenly.common.event.payload.SeatsReservedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Idempotent Kafka consumer handling Seat Inventory Saga responses and expiration events.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BookingSagaConsumer {

    private final ObjectMapper objectMapper;
    private final ProcessedEventRepository processedEventRepository;
    private final BookingTransactionService transactionService;
    private final SeatReleaseExecutor seatReleaseExecutor;
    private final TransactionTemplate transactionTemplate;

    @KafkaListener(topics = KafkaTopics.SEATS_RESERVED, groupId = "${spring.kafka.consumer.group-id:booking-group}")
    public void onSeatsReserved(String rawMessage) {
        EventEnvelope<SeatsReservedEvent> envelope = parseEnvelope(
                rawMessage,
                new TypeReference<>() {}
        );
        AtomicBoolean compensateAfterCommit = new AtomicBoolean(false);
        processIdempotently(envelope, envelope.payload().bookingId(), payload -> {
            BookingTransactionService.AwaitingPaymentResult outcome = transactionService.markAwaitingPayment(
                    payload.bookingId(),
                    payload.lockExpiresAt(),
                    envelope.correlationId()
            );
            compensateAfterCommit.set(outcome.compensationScheduled());
        });

        if (compensateAfterCommit.get()) {
            seatReleaseExecutor.executeImmediateRelease(
                    envelope.payload().bookingId(),
                    envelope.correlationId()
            );
        }
    }

    @KafkaListener(topics = KafkaTopics.SEATS_RESERVATION_FAILED, groupId = "${spring.kafka.consumer.group-id:booking-group}")
    public void onSeatsReservationFailed(String rawMessage) {
        EventEnvelope<SeatsReservationFailedEvent> envelope = parseEnvelope(
                rawMessage,
                new TypeReference<>() {}
        );
        processIdempotently(envelope, envelope.payload().bookingId(), payload -> transactionService.markReservationFailed(
                payload.bookingId(),
                payload.reason() != null ? payload.reason() : "Requested seats could not be reserved",
                false,
                envelope.correlationId()
        ));
    }

    @KafkaListener(topics = KafkaTopics.SEATS_EXPIRED, groupId = "${spring.kafka.consumer.group-id:booking-group}")
    public void onSeatsExpired(String rawMessage) {
        EventEnvelope<SeatsExpiredEvent> envelope = parseEnvelope(
                rawMessage,
                new TypeReference<>() {}
        );
        processIdempotently(envelope, envelope.payload().bookingId(), payload -> transactionService.expireIfEligible(
                payload.bookingId(),
                envelope.correlationId()
        ));
    }

    private <T> void processIdempotently(EventEnvelope<T> envelope, UUID bookingId, Consumer<T> handler) {
        transactionTemplate.executeWithoutResult(status -> {
            int inserted = processedEventRepository.insertIfAbsent(
                    envelope.eventId(),
                    envelope.eventType() != null ? envelope.eventType() : "UNKNOWN",
                    bookingId,
                    Instant.now().truncatedTo(ChronoUnit.MILLIS)
            );
            if (inserted == 0) {
                log.debug("Skipping already processed Kafka event {} ({})", envelope.eventId(), envelope.eventType());
                return;
            }

            handler.accept(envelope.payload());
        });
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
