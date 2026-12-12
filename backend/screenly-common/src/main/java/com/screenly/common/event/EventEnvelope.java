package com.screenly.common.event;

import java.time.Instant;
import java.util.UUID;

/**
 * Uniform event envelope wrapping every Kafka message published in Screenly.
 *
 * @param <T> strongly typed event payload
 */
public record EventEnvelope<T>(
        UUID eventId,
        String eventType,
        String correlationId,
        Instant occurredAt,
        String source,
        T payload
) {
    public static <T> EventEnvelope<T> create(String eventType, String correlationId, String source, T payload) {
        return new EventEnvelope<>(
                UUID.randomUUID(),
                eventType,
                correlationId,
                Instant.now(),
                source,
                payload
        );
    }
}
