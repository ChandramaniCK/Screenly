package com.screenly.booking.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.booking.client.SeatInventoryClient;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.repository.ProcessedEventRepository;
import com.screenly.booking.service.impl.BookingTransactionService;
import com.screenly.booking.service.impl.PaymentConfirmationExecutor;
import com.screenly.booking.service.impl.SeatReleaseExecutor;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.PaymentFailedEvent;
import com.screenly.common.event.payload.PaymentSuccessEvent;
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
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Idempotent Kafka consumer handling Seat Inventory and Payment Saga events.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BookingSagaConsumer {

    private final ObjectMapper objectMapper;
    private final ProcessedEventRepository processedEventRepository;
    private final BookingTransactionService transactionService;
    private final SeatReleaseExecutor seatReleaseExecutor;
    private final PaymentConfirmationExecutor paymentConfirmationExecutor;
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

    @KafkaListener(topics = KafkaTopics.PAYMENT_SUCCESS, groupId = "${spring.kafka.consumer.group-id:booking-group}")
    public void onPaymentSuccess(String rawMessage) {
        EventEnvelope<PaymentSuccessEvent> envelope = parseEnvelope(
                rawMessage,
                new TypeReference<>() {}
        );
        PaymentSuccessEvent payload = envelope.payload();
        if (payload.bookingId() == null || payload.transactionReference() == null || payload.transactionReference().isBlank()) {
            throw new IllegalArgumentException("PaymentSuccessEvent is missing bookingId or transactionReference");
        }
        String eventType = (envelope.eventType() != null && !envelope.eventType().isBlank())
                ? envelope.eventType()
                : "PaymentSuccessEvent";

        BookingTransactionService.PaymentConfirmBeginResult begin = transactionService.beginPaymentConfirmation(
                envelope.eventId(),
                eventType,
                payload,
                paymentConfirmationExecutor.getLeaseDurationMs()
        );

        switch (begin.action()) {
            case NOT_FOUND, ALREADY_PROCESSED -> {
                return;
            }
            case IN_FLIGHT -> {
                log.info("PaymentSuccessEvent {} arrived while booking {} already has an active PAYMENT_CONFIRM lease",
                        envelope.eventId(), payload.bookingId());
                return;
            }
            case MISMATCH_RECONCILE -> {
                String statusName = begin.bookingStatus() != null ? begin.bookingStatus().name() : "TERMINAL";
                log.error("PaymentSuccessEvent {} collided with terminal booking {} in status {}; executing durable PAYMENT_RECONCILE",
                        envelope.eventId(), payload.bookingId(), statusName);
                paymentConfirmationExecutor.recordTerminalMismatchMetric(statusName);
                if (begin.task() != null) {
                    paymentConfirmationExecutor.executeClaimedReconciliation(begin.task(), envelope.correlationId());
                }
                return;
            }
            case CLAIMED -> paymentConfirmationExecutor.executeClaimedConfirmation(
                    begin.task(),
                    envelope.correlationId(),
                    true
            );
        }
    }

    @KafkaListener(topics = KafkaTopics.PAYMENT_FAILED, groupId = "${spring.kafka.consumer.group-id:booking-group}")
    public void onPaymentFailed(String rawMessage) {
        EventEnvelope<PaymentFailedEvent> envelope = parseEnvelope(
                rawMessage,
                new TypeReference<>() {}
        );
        PaymentFailedEvent payload = envelope.payload();
        if (payload.bookingId() == null) {
            throw new IllegalArgumentException("PaymentFailedEvent is missing bookingId");
        }
        String eventType = (envelope.eventType() != null && !envelope.eventType().isBlank())
                ? envelope.eventType()
                : "PaymentFailedEvent";

        boolean cancelled = transactionService.cancelBookingFromPaymentFailure(
                envelope.eventId(),
                eventType,
                payload,
                envelope.correlationId()
        );
        if (cancelled) {
            seatReleaseExecutor.executeImmediateRelease(payload.bookingId(), envelope.correlationId());
        }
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
