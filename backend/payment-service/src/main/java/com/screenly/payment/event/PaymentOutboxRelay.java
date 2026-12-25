package com.screenly.payment.event;

import com.screenly.payment.entity.OutboxEvent;
import com.screenly.payment.entity.OutboxStatus;
import com.screenly.payment.repository.OutboxEventRepository;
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
 * Publishes pending Payment outbox events to Kafka using short TX1 claim -> Kafka send -> TX2 update
 * transactions so database locks and connections are never held across Kafka network I/O.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentOutboxRelay {

    public record ClaimedOutboxEvent(
            UUID id,
            String aggregateId,
            String eventType,
            String topic,
            String payload,
            int retryCount,
            Instant lockedUntil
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
                recordAttemptFailure(event, "Thread interrupted while sending payment event to Kafka");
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
                log.error("Marked {} payment outbox event(s) FAILED after processing lease expiry exhaustion", expiredFailed);
                incrementFailedMetric("LEASE_EXPIRED", "unknown", expiredFailed);
            }
            int requeued = outboxEventRepository.requeueExpiredLeases(now, maxRetries);
            if (requeued > 0) {
                log.warn("Requeued {} payment outbox event(s) with expired processing leases", requeued);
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
                            e.getRetryCount(),
                            leaseUntil
                    ))
                    .toList();
        });
    }

    private void markPublished(ClaimedOutboxEvent event) {
        transactionTemplate.executeWithoutResult(status -> {
            int updated = outboxEventRepository.markPublishedIfProcessing(
                    event.id(),
                    event.lockedUntil(),
                    currentMillis()
            );
            if (updated == 0) {
                log.warn("Payment outbox event {} lost lease ownership (expected lockedUntil={}) when marking PUBLISHED",
                        event.id(), event.lockedUntil());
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
                    event.lockedUntil(),
                    nextStatus,
                    attempts,
                    truncatedError
            );
            if (updated == 0) {
                log.warn("Payment outbox event {} lost lease ownership (expected lockedUntil={}) when recording failure",
                        event.id(), event.lockedUntil());
                return;
            }
            if (nextStatus == OutboxStatus.FAILED) {
                log.error("Payment outbox event {} reached max retries ({}) and is marked FAILED: {}",
                        event.id(), maxRetries, truncatedError);
                incrementFailedMetric(event.eventType(), event.topic(), 1);
            } else {
                log.warn("Failed to publish payment outbox event {} (attempt {}/{}); requeued to PENDING: {}",
                        event.id(), attempts, maxRetries, truncatedError);
            }
        });
    }

    private void incrementFailedMetric(String eventType, String topic, double amount) {
        MeterRegistry registry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        if (registry != null) {
            Counter.builder("screenly.payment.outbox.failed")
                    .tag("event_type", eventType != null ? eventType : "unknown")
                    .tag("topic", topic != null ? topic : "unknown")
                    .register(registry)
                    .increment(amount);
        }
    }

    private static Instant currentMillis() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    private static String truncateError(String error) {
        if (error == null || error.isBlank()) {
            return "Kafka send failed";
        }
        return error.length() > 500 ? error.substring(0, 500) : error;
    }
}
