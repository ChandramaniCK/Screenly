package com.screenly.catalog.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.EventEnvelope;
import com.screenly.catalog.entity.OutboxEvent;
import com.screenly.catalog.entity.OutboxStatus;
import com.screenly.catalog.repository.OutboxEventRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

/**
 * Persists domain events into outbox_events inside the caller's active database transaction.
 */
@Service
@RequiredArgsConstructor
public class CatalogOutboxWriter {

    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;

    @Transactional(propagation = Propagation.MANDATORY)
    public <T> void enqueue(
            String aggregateType,
            String aggregateId,
            String eventType,
            String topic,
            String correlationId,
            T payload
    ) {
        EventEnvelope<T> envelope = EventEnvelope.create(eventType, correlationId, "event-catalog-service", payload);
        String serialized;
        try {
            serialized = objectMapper.writeValueAsString(envelope);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize outbox event payload for " + eventType, ex);
        }

        OutboxEvent event = OutboxEvent.builder()
                .aggregateType(aggregateType)
                .aggregateId(aggregateId)
                .eventType(eventType)
                .topic(topic)
                .payload(serialized)
                .status(OutboxStatus.PENDING)
                .retryCount(0)
                .build();
        outboxEventRepository.save(event);
    }
}
