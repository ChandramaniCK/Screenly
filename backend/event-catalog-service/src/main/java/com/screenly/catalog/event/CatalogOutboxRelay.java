package com.screenly.catalog.event;

import com.screenly.catalog.entity.OutboxEvent;
import com.screenly.catalog.entity.OutboxStatus;
import com.screenly.catalog.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Polls pending outbox events and publishes them reliably to Kafka.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CatalogOutboxRelay {

    private static final int MAX_RETRIES = 5;

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${screenly.outbox.batch-size:50}")
    private int batchSize;

    @Scheduled(fixedDelayString = "${screenly.outbox.poll-interval-ms:2000}")
    @Transactional
    public void publishPendingEvents() {
        List<OutboxEvent> batch = outboxEventRepository.claimPendingBatch(batchSize);
        for (OutboxEvent event : batch) {
            try {
                kafkaTemplate.send(event.getTopic(), event.getAggregateId(), event.getPayload())
                        .get(5, TimeUnit.SECONDS);
                event.setStatus(OutboxStatus.PUBLISHED);
                event.setPublishedAt(Instant.now());
            } catch (Exception ex) {
                int attempts = event.getRetryCount() + 1;
                event.setRetryCount(attempts);
                if (attempts >= MAX_RETRIES) {
                    event.setStatus(OutboxStatus.FAILED);
                }
                log.warn("Failed to publish outbox event {} (attempt {}): {}", event.getId(), attempts, ex.getMessage());
            }
        }
    }
}
