package com.screenly.inventory.event;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.ShowCreatedEvent;
import com.screenly.inventory.service.ShowMaterializationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes ShowCreatedEvent messages from Event Catalog to materialize show seat inventories.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ShowCreatedConsumer {

    private final ObjectMapper objectMapper;
    private final ShowMaterializationService showMaterializationService;

    @KafkaListener(topics = KafkaTopics.SHOW_CREATED, groupId = "${spring.kafka.consumer.group-id:inventory-group}")
    public void onShowCreated(String rawMessage) {
        EventEnvelope<ShowCreatedEvent> envelope = parseEnvelope(rawMessage);
        showMaterializationService.handleShowCreated(envelope);
    }

    private EventEnvelope<ShowCreatedEvent> parseEnvelope(String rawMessage) {
        if (rawMessage == null || rawMessage.isBlank()) {
            throw new IllegalArgumentException("Kafka message payload must not be blank");
        }
        try {
            EventEnvelope<ShowCreatedEvent> envelope = objectMapper.readValue(
                    rawMessage,
                    new TypeReference<>() {}
            );
            if (envelope == null || envelope.eventId() == null || envelope.payload() == null) {
                throw new IllegalArgumentException("ShowCreatedEvent envelope is missing eventId or payload");
            }
            return envelope;
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Malformed ShowCreatedEvent JSON payload", ex);
        }
    }
}
