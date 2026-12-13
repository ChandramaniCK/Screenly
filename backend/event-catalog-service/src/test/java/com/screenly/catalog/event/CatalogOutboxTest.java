package com.screenly.catalog.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.screenly.catalog.entity.OutboxEvent;
import com.screenly.catalog.entity.OutboxStatus;
import com.screenly.catalog.repository.OutboxEventRepository;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.ShowCreatedEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CatalogOutboxTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private ObjectMapper objectMapper;
    private CatalogOutboxWriter writer;
    private CatalogOutboxRelay relay;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        writer = new CatalogOutboxWriter(outboxEventRepository, objectMapper);
        relay = new CatalogOutboxRelay(outboxEventRepository, kafkaTemplate);
        ReflectionTestUtils.setField(relay, "batchSize", 50);
    }

    @Test
    void outboxWriterShouldPersistSerializedEnvelopeAsPending() {
        UUID showId = UUID.randomUUID();
        ShowCreatedEvent payload = new ShowCreatedEvent(
                showId, UUID.randomUUID(), "Horizon of Stars", "MOVIE",
                UUID.randomUUID(), "Grand Plex", "Bengaluru", UUID.randomUUID(), "Audi 1",
                Instant.now(), List.of(new ShowCreatedEvent.SeatDefinition("A1", "A", 1, "REGULAR", new BigDecimal("250.00")))
        );

        writer.enqueue("Show", showId.toString(), "ShowCreatedEvent", KafkaTopics.SHOW_CREATED, "corr-1", payload);

        ArgumentCaptor<OutboxEvent> captor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(captor.capture());

        OutboxEvent saved = captor.getValue();
        assertThat(saved.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(saved.getTopic()).isEqualTo(KafkaTopics.SHOW_CREATED);
        assertThat(saved.getPayload()).contains("ShowCreatedEvent", "Horizon of Stars", "corr-1");
    }

    @Test
    void outboxRelayShouldMarkPublishedOnSuccessAndFailedAfterMaxRetries() {
        OutboxEvent okEvent = OutboxEvent.builder()
                .id(UUID.randomUUID()).aggregateType("Show").aggregateId("show-1")
                .eventType("ShowCreatedEvent").topic(KafkaTopics.SHOW_CREATED)
                .payload("{}").status(OutboxStatus.PENDING).retryCount(0).build();
        OutboxEvent failingEvent = OutboxEvent.builder()
                .id(UUID.randomUUID()).aggregateType("Show").aggregateId("show-2")
                .eventType("ShowCreatedEvent").topic(KafkaTopics.SHOW_CREATED)
                .payload("{}").status(OutboxStatus.PENDING).retryCount(4).build();

        when(outboxEventRepository.claimPendingBatch(anyInt())).thenReturn(List.of(okEvent, failingEvent));

        CompletableFuture<SendResult<String, String>> successFuture = CompletableFuture.completedFuture(mock(SendResult.class));
        CompletableFuture<SendResult<String, String>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Kafka broker unreachable"));

        when(kafkaTemplate.send(KafkaTopics.SHOW_CREATED, "show-1", "{}")).thenReturn(successFuture);
        when(kafkaTemplate.send(KafkaTopics.SHOW_CREATED, "show-2", "{}")).thenReturn(failedFuture);

        relay.publishPendingEvents();

        assertThat(okEvent.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(okEvent.getPublishedAt()).isNotNull();

        assertThat(failingEvent.getRetryCount()).isEqualTo(5);
        assertThat(failingEvent.getStatus()).isEqualTo(OutboxStatus.FAILED);
    }
}
