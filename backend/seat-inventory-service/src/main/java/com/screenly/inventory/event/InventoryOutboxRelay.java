package com.screenly.inventory.event;

import com.screenly.inventory.entity.OutboxEvent;
import com.screenly.inventory.entity.OutboxStatus;
import com.screenly.inventory.repository.OutboxEventRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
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
 * Publishes pending Inventory outbox events to Kafka using short TX1 claim -> external Kafka I/O -> TX2 update
 * transactions so database connections and row locks are never held across Kafka network calls.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class InventoryOutboxRelay {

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
    private int batchSize = 25;

    @Value("${screenly.outbox.max-retries:5}")
    private int maxRetries = 5;

    @Value("${screenly.outbox.lease-duration-ms:90000}")
    private long leaseDurationMs = 90000L;

    @Value("${screenly.outbox.send-timeout-ms:3000}")
    private long sendTimeoutMs = 3000L;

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
                recordAttemptFailure(event, "Thread interrupted while sending Inventory event to Kafka");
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
                log.error("Marked {} Inventory outbox event(s) FAILED after lease expiry exhaustion", expiredFailed);
                incrementFailedMetric("LEASE_EXPIRED", "unknown", expiredFailed);
            }
            int requeued = outboxEventRepository.requeueExpiredLeases(now, maxRetries);
            if (requeued > 0) {
                log.warn("Requeued {} Inventory outbox event(s) with expired processing leases", requeued);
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
                log.warn("Inventory outbox event {} left PROCESSING state before marking PUBLISHED", event.id());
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
                log.warn("Inventory outbox event {} left PROCESSING state before recording failure", event.id());
                return;
            }
            if (nextStatus == OutboxStatus.FAILED) {
                log.error("Inventory outbox event {} reached max retries ({}) and is marked FAILED: {}",
                        event.id(), maxRetries, truncatedError);
                incrementFailedMetric(event.eventType(), event.topic(), 1);
            } else {
                log.warn("Failed publishing Inventory outbox event {} (attempt {}/{}); requeued to PENDING: {}",
                        event.id(), attempts, maxRetries, truncatedError);
            }
        });
    }

    private void incrementFailedMetric(String eventType, String topic, double amount) {
        MeterRegistry registry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        if (registry != null) {
            Counter.builder("screenly.inventory.outbox.failed")
                    .description("Total Inventory outbox events marked FAILED after exhausting retries or leases")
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
