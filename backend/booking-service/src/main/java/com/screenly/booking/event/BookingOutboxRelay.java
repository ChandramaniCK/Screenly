package com.screenly.booking.event;

import com.screenly.booking.entity.OutboxEvent;
import com.screenly.booking.entity.OutboxStatus;
import com.screenly.booking.repository.OutboxEventRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Relays pending outbox events to Kafka using short claim/update transactions
 * so PostgreSQL locks and connections are never held across Kafka network I/O.
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "screenly.scheduling.enabled", matchIfMissing = true)
@RequiredArgsConstructor
public class BookingOutboxRelay {

    public record ClaimedOutboxEvent(
            UUID id,
            String aggregateId,
            String eventType,
            String topic,
            String payload,
            int retryCount
    ) {
    }

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ObjectProvider<MeterRegistry> meterRegistryProvider;

    @Value("${screenly.outbox.batch-size:25}")
    private int batchSize;

    @Value("${screenly.outbox.max-retries:5}")
    private int maxRetries;

    @Value("${screenly.outbox.lease-duration-ms:90000}")
    private long leaseDurationMs = 90000L;

    @Value("${screenly.outbox.send-timeout-ms:3000}")
    private long sendTimeoutMs;

    @Scheduled(fixedDelayString = "${screenly.outbox.poll-interval-ms:2000}")
    public void publishPendingEvents() {
        List<ClaimedOutboxEvent> claimedBatch = claimNextBatch();
        if (claimedBatch == null || claimedBatch.isEmpty()) {
            return;
        }

        for (ClaimedOutboxEvent event : claimedBatch) {
            try {
                kafkaTemplate.send(event.topic(), event.aggregateId(), event.payload())
                        .get(sendTimeoutMs, TimeUnit.MILLISECONDS);
                markPublished(event);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                recordAttemptFailure(event, "Thread interrupted while sending to Kafka");
                break;
            } catch (Exception ex) {
                recordAttemptFailure(event, ex.getMessage());
            }
        }
    }

    public List<ClaimedOutboxEvent> claimNextBatch() {
        return transactionTemplate.execute(status -> {
            Instant now = currentMillis();
            int expiredFailed = outboxEventRepository.failExpiredLeasesAtMaxRetries(now, maxRetries);
            if (expiredFailed > 0) {
                log.error("Marked {} booking outbox event(s) FAILED after processing lease expiry exhaustion", expiredFailed);
                incrementFailedMetric("LEASE_EXPIRED", "unknown", expiredFailed);
            }
            int requeued = outboxEventRepository.requeueExpiredLeases(now, maxRetries);
            if (requeued > 0) {
                log.warn("Requeued {} booking outbox event(s) with expired processing leases", requeued);
            }

            List<OutboxEvent> batch = outboxEventRepository.claimPendingBatch(batchSize);
            if (batch.isEmpty()) {
                return List.of();
            }

            Instant leaseUntil = currentMillis().plusMillis(leaseDurationMs);
            for (OutboxEvent event : batch) {
                event.setStatus(OutboxStatus.PROCESSING);
                event.setLockedUntil(leaseUntil);
            }
            outboxEventRepository.saveAllAndFlush(batch);

            return batch.stream()
                    .map(e -> new ClaimedOutboxEvent(
                            e.getId(),
                            e.getAggregateId(),
                            e.getEventType(),
                            e.getTopic(),
                            e.getPayload(),
                            e.getRetryCount()
                    ))
                    .toList();
        });
    }

    private void markPublished(ClaimedOutboxEvent event) {
        transactionTemplate.executeWithoutResult(status -> {
            int updated = outboxEventRepository.markPublishedIfProcessing(event.id(), currentMillis());
            if (updated == 0) {
                log.warn("Outbox event {} was no longer in PROCESSING state when marking PUBLISHED", event.id());
            }
        });
    }

    private void recordAttemptFailure(ClaimedOutboxEvent event, String errorMessage) {
        int attempts = event.retryCount() + 1;
        OutboxStatus nextStatus = attempts >= maxRetries ? OutboxStatus.FAILED : OutboxStatus.PENDING;
        String truncatedError = truncateError(errorMessage);

        transactionTemplate.executeWithoutResult(status -> {
            int updated = outboxEventRepository.markAttemptFailedIfProcessing(
                    event.id(),
                    nextStatus,
                    attempts,
                    truncatedError
            );
            if (updated == 0) {
                log.warn("Outbox event {} was no longer in PROCESSING state when recording failure", event.id());
                return;
            }
            if (nextStatus == OutboxStatus.FAILED) {
                log.error("Booking outbox event {} reached max retries ({}) and is marked FAILED: {}",
                        event.id(), maxRetries, truncatedError);
                incrementFailedMetric(event.eventType(), event.topic(), 1);
            } else {
                log.warn("Failed to publish booking outbox event {} (attempt {}/{}); requeued to PENDING: {}",
                        event.id(), attempts, maxRetries, truncatedError);
            }
        });
    }

    private void incrementFailedMetric(String eventType, String topic, double amount) {
        MeterRegistry registry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        if (registry != null) {
            Counter.builder("screenly.booking.outbox.failed")
                    .description("Total booking outbox events marked FAILED after exhausting retries or leases")
                    .tag("event_type", eventType)
                    .tag("topic", topic)
                    .register(registry)
                    .increment(amount);
        }
    }

    private Instant currentMillis() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    private String truncateError(String message) {
        if (message == null || message.isBlank()) {
            return "Unknown Kafka publishing error";
        }
        String trimmed = message.trim();
        return trimmed.length() > 500 ? trimmed.substring(0, 500) : trimmed;
    }
}
