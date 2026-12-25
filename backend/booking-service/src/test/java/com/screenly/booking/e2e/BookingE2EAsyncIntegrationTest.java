package com.screenly.booking.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.booking.ManualSchedulingTestConfig;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingRecoveryTask;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.entity.OutboxEvent;
import com.screenly.booking.entity.OutboxStatus;
import com.screenly.booking.entity.ProcessedEvent;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.entity.RecoveryTaskType;
import com.screenly.booking.event.BookingOutboxRelay;
import com.screenly.booking.event.KafkaTopicConfig;
import com.screenly.booking.repository.BookingRecoveryTaskRepository;
import com.screenly.booking.repository.BookingRepository;
import com.screenly.booking.repository.OutboxEventRepository;
import com.screenly.booking.repository.ProcessedEventRepository;
import com.screenly.booking.service.impl.BookingStaleLockScheduler;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.SeatsReservationFailedEvent;
import com.screenly.common.event.payload.SeatsReservedEvent;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.math.BigDecimal;
import java.net.http.HttpResponse;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * End-to-end tests in ASYNC_EVENT mode verifying Gateway -> UserService / EventCatalogService / BookingService,
 * asynchronous outbox reservation commands, Kafka Saga replies, late-event compensation, and stale-lock reconciliation.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ManualSchedulingTestConfig.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class BookingE2EAsyncIntegrationTest {

    private static final E2ETestEnvironment ENV = E2ETestEnvironment.getOrStart();
    private static final String CONSUMER_GROUP_ID = "booking-e2e-async-" + UUID.randomUUID();

    @DynamicPropertySource
    static void registerDynamicProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", ENV::getBookingJdbcUrl);
        registry.add("spring.datasource.username", ENV::getDbUsername);
        registry.add("spring.datasource.password", ENV::getDbPassword);
        registry.add("spring.kafka.bootstrap-servers", ENV::getKafkaBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> CONSUMER_GROUP_ID);
        registry.add("screenly.catalog.base-url", ENV::getEventCatalogBaseUrl);
        registry.add("screenly.inventory.base-url", ENV::getInventoryBaseUrl);
        registry.add("screenly.inventory.reservation-mode", () -> "ASYNC_EVENT");
        registry.add("screenly.internal-auth.secret", () -> E2ETestEnvironment.TEST_INTERNAL_AUTH_SECRET);
        registry.add("screenly.internal-auth.max-age-seconds", () -> "60");
        registry.add("screenly.internal-service-auth.secret", () -> E2ETestEnvironment.TEST_INTERNAL_SERVICE_SECRET);
        registry.add("screenly.internal-service-auth.max-age-seconds", () -> "60");
        registry.add("screenly.booking.reconciliation.stale-threshold-ms", () -> "10000");
        registry.add("screenly.scheduling.enabled", () -> "true");
    }

    @LocalServerPort
    private int bookingPort;

    @Autowired
    private BookingRepository bookingRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private BookingRecoveryTaskRepository recoveryTaskRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private BookingOutboxRelay outboxRelay;

    @Autowired
    private BookingStaleLockScheduler staleLockScheduler;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    private ServiceProcessRunner gateway;
    private String gatewayBaseUrl;
    private String adminToken;
    private ObjectMapper objectMapper;

    @BeforeAll
    void startGatewayAndAuthenticateAdmin() throws Exception {
        for (MessageListenerContainer container : kafkaListenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, 3);
        }
        this.objectMapper = ENV.getObjectMapper();
        this.gateway = ENV.startGatewayForBookingPort(bookingPort);
        this.gatewayBaseUrl = gateway.getBaseUrl();
        this.adminToken = ENV.loginViaGateway(
                gatewayBaseUrl,
                E2ETestEnvironment.TEST_ADMIN_EMAIL,
                E2ETestEnvironment.TEST_ADMIN_PASSWORD
        );
    }

    @AfterAll
    void stopGateway() {
        if (gateway != null) {
            gateway.close();
        }
    }

    @BeforeEach
    void resetPerTestState() {
        ENV.getInventoryDouble().reset();
        jdbcTemplate.execute("TRUNCATE TABLE booking_recovery_tasks, booking_seats, bookings, outbox_events, processed_events CASCADE");
    }

    @Test
    void asyncHappyPathTransitionsPendingToAwaitingPaymentOnKafkaSeatsReserved() throws Exception {
        E2ETestEnvironment.CatalogShowFixture show = ENV.createCatalogFixtureViaGateway(gatewayBaseUrl, adminToken);
        E2ETestEnvironment.RegisteredUser customer = ENV.registerUserViaGateway(
                gatewayBaseUrl, "Async Customer", "async-" + UUID.randomUUID() + "@screenly.dev", "StrongPass!2026");

        HttpResponse<String> created = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("A1", "A2"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "async-happy")
        );
        assertThat(created.statusCode()).isEqualTo(201);
        JsonNode createdData = objectMapper.readTree(created.body()).path("data");
        UUID bookingId = UUID.fromString(createdData.path("id").asText());
        String bookingReference = createdData.path("bookingReference").asText();
        assertThat(createdData.path("status").asText()).isEqualTo("PENDING_SEAT_LOCK");
        assertThat(createdData.path("totalAmount").decimalValue()).isEqualByComparingTo("600.00");

        // No synchronous Inventory reservation HTTP call was issued
        assertThat(ENV.getInventoryDouble().getRequestsMatching("POST", "/api/inventory/reservations")).isEmpty();

        // Outbox publishes SeatReservationRequestedEvent to Kafka
        outboxRelay.publishPendingEvents();
        List<String> reservationRequests = ENV.awaitTopicMessagesContaining(
                KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC, bookingId.toString(), Duration.ofSeconds(10));
        assertThat(reservationRequests).anyMatch(msg -> msg.contains(bookingId.toString()));

        // Simulate downstream Inventory publishing SeatsReservedEvent
        UUID reservedEventId = UUID.randomUUID();
        EventEnvelope<SeatsReservedEvent> reservedEnvelope = new EventEnvelope<>(
                reservedEventId,
                "SeatsReservedEvent",
                "e2e-async-reserved",
                Instant.now(),
                "inventory-test-double",
                new SeatsReservedEvent(
                        bookingId,
                        bookingReference,
                        customer.userId(),
                        customer.email(),
                        show.showId(),
                        List.of("A1", "A2"),
                        new BigDecimal("600.00"),
                        "INR",
                        Instant.now().plusSeconds(300)
                )
        );
        ENV.publishKafkaMessage(
                KafkaTopics.SEATS_RESERVED,
                bookingId.toString(),
                objectMapper.writeValueAsString(reservedEnvelope)
        );

        awaitProcessedEvent(reservedEventId);

        outboxRelay.publishPendingEvents();
        List<String> createdMessages = ENV.awaitTopicMessagesContaining(
                KafkaTopics.BOOKING_CREATED, bookingId.toString(), Duration.ofSeconds(10));
        assertThat(createdMessages).anyMatch(msg -> msg.contains(bookingId.toString()));

        // Verify ProcessedEvent carries bookingId and Gateway GET reflects AWAITING_PAYMENT
        ProcessedEvent processed = processedEventRepository.findById(reservedEventId).orElseThrow();
        assertThat(processed.getBookingId()).isEqualTo(bookingId);

        HttpResponse<String> getResponse = ENV.sendHttp(
                "GET",
                gatewayBaseUrl + "/api/bookings/" + bookingId,
                null,
                Map.of("Authorization", "Bearer " + customer.accessToken())
        );
        assertThat(getResponse.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(getResponse.body()).path("data").path("status").asText())
                .isEqualTo("AWAITING_PAYMENT");
    }

    @Test
    void asyncFailureAndCancellationRacingLateSeatsReservedCompensateSafely() throws Exception {
        E2ETestEnvironment.CatalogShowFixture show = ENV.createCatalogFixtureViaGateway(gatewayBaseUrl, adminToken);
        E2ETestEnvironment.RegisteredUser customer = ENV.registerUserViaGateway(
                gatewayBaseUrl, "Async Fail User", "async-fail-" + UUID.randomUUID() + "@screenly.dev", "StrongPass!2026");

        // 1. SeatsReservationFailedEvent transitions booking to FAILED
        HttpResponse<String> failCandidate = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("B1"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "async-fail-1")
        );
        assertThat(failCandidate.statusCode()).isEqualTo(201);
        JsonNode failJson = objectMapper.readTree(failCandidate.body()).path("data");
        UUID failedBookingId = UUID.fromString(failJson.path("id").asText());
        String failedBookingRef = failJson.path("bookingReference").asText();

        UUID failEventId = UUID.randomUUID();
        EventEnvelope<SeatsReservationFailedEvent> failEnvelope = new EventEnvelope<>(
                failEventId,
                "SeatsReservationFailedEvent",
                "e2e-async-fail",
                Instant.now(),
                "inventory-test-double",
                new SeatsReservationFailedEvent(
                        failedBookingId,
                        failedBookingRef,
                        show.showId(),
                        List.of("B1"),
                        List.of("B1"),
                        "Seats unavailable"
                )
        );
        ENV.publishKafkaMessage(
                KafkaTopics.SEATS_RESERVATION_FAILED,
                failedBookingId.toString(),
                objectMapper.writeValueAsString(failEnvelope)
        );
        awaitProcessedEvent(failEventId);

        Booking failed = bookingRepository.findById(failedBookingId).orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(BookingStatus.FAILED);
        assertThat(failed.getFailureReason()).isEqualTo("Seats unavailable");

        // 2. Cancel PENDING_SEAT_LOCK booking before SeatsReservedEvent arrives; late reservation triggers release HTTP call
        HttpResponse<String> cancelCandidate = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("B2"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "async-race-cancel")
        );
        assertThat(cancelCandidate.statusCode()).isEqualTo(201);
        JsonNode racedJson = objectMapper.readTree(cancelCandidate.body()).path("data");
        UUID racedBookingId = UUID.fromString(racedJson.path("id").asText());
        String racedBookingRef = racedJson.path("bookingReference").asText();

        HttpResponse<String> cancelResp = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings/" + racedBookingId + "/cancel",
                "{\"reason\":\"Cancelled before lock reply\"}",
                Map.of("Authorization", "Bearer " + customer.accessToken())
        );
        assertThat(cancelResp.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(cancelResp.body()).path("data").path("status").asText()).isEqualTo("CANCELLED");

        // Inventory test double records that late reservation existed and then gets released by Saga consumer
        ENV.getInventoryDouble().putReservation(
                racedBookingId, show.showId(), "RESERVED", List.of("B2"), Instant.now().plusSeconds(300));
        UUID lateReservedId = UUID.randomUUID();
        EventEnvelope<SeatsReservedEvent> lateReserved = new EventEnvelope<>(
                lateReservedId,
                "SeatsReservedEvent",
                "e2e-race-reserved",
                Instant.now(),
                "inventory-test-double",
                new SeatsReservedEvent(
                        racedBookingId,
                        racedBookingRef,
                        customer.userId(),
                        customer.email(),
                        show.showId(),
                        List.of("B2"),
                        new BigDecimal("525.00"),
                        "INR",
                        Instant.now().plusSeconds(300)
                )
        );
        ENV.publishKafkaMessage(
                KafkaTopics.SEATS_RESERVED,
                racedBookingId.toString(),
                objectMapper.writeValueAsString(lateReserved)
        );
        awaitProcessedEvent(lateReservedId);

        assertThat(bookingRepository.findById(racedBookingId).orElseThrow().getStatus()).isEqualTo(BookingStatus.CANCELLED);
        Instant releaseDeadline = Instant.now().plusSeconds(5);
        while (Instant.now().isBefore(releaseDeadline)
                && !"RELEASED".equals(ENV.getInventoryDouble().getStoredReservation(racedBookingId).status())) {
            Thread.sleep(100);
        }
        assertThat(ENV.getInventoryDouble().getStoredReservation(racedBookingId).status()).isEqualTo("RELEASED");
    }

    @Test
    void reconcilesStaleAsyncBookingSafelyAcrossWaitAsyncAndLostKafkaReply() throws Exception {
        E2ETestEnvironment.CatalogShowFixture show = ENV.createCatalogFixtureViaGateway(gatewayBaseUrl, adminToken);
        E2ETestEnvironment.RegisteredUser customer = ENV.registerUserViaGateway(
                gatewayBaseUrl, "Stale Async User", "stale-" + UUID.randomUUID() + "@screenly.dev", "StrongPass!2026");

        HttpResponse<String> created = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("C1"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "stale-async-1")
        );
        assertThat(created.statusCode()).isEqualTo(201);
        UUID bookingId = UUID.fromString(objectMapper.readTree(created.body()).path("data").path("id").asText());

        // Publish reservation-request outbox command, age booking past stale threshold
        outboxRelay.publishPendingEvents();
        assertThat(outboxEventRepository.findAll().stream()
                .filter(ev -> bookingId.toString().equals(ev.getAggregateId()))
                .toList())
                .singleElement()
                .extracting(OutboxEvent::getStatus)
                .isEqualTo(OutboxStatus.PUBLISHED);

        jdbcTemplate.update(
                "UPDATE bookings SET created_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(60)), bookingId
        );

        // 1. When Inventory returns 404 NOT_FOUND for a published ASYNC_EVENT command -> WAIT_ASYNC (not failed!)
        staleLockScheduler.reconcileStaleBookings();
        assertThat(bookingRepository.findById(bookingId).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        BookingRecoveryTask waitTask = recoveryTaskRepository
                .findByBookingIdAndTaskType(bookingId, RecoveryTaskType.STALE_LOCK_RECONCILE).orElseThrow();
        assertThat(waitTask.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(waitTask.getRetryCount()).isZero();

        // 2. When Inventory actually holds RESERVED seats (lost Kafka reply) -> reconciliation promotes to AWAITING_PAYMENT
        ENV.getInventoryDouble().putReservation(
                bookingId, show.showId(), "RESERVED", List.of("C1"), Instant.now().plusSeconds(300));
        jdbcTemplate.update(
                "UPDATE booking_recovery_tasks SET next_attempt_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(5)), waitTask.getId()
        );
        staleLockScheduler.reconcileStaleBookings();

        assertThat(bookingRepository.findById(bookingId).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.AWAITING_PAYMENT);
        assertThat(recoveryTaskRepository.findById(waitTask.getId()).orElseThrow().getStatus())
                .isEqualTo(RecoveryTaskStatus.SUCCEEDED);

        outboxRelay.publishPendingEvents();
        List<String> createdKafka = ENV.awaitTopicMessagesContaining(
                KafkaTopics.BOOKING_CREATED, bookingId.toString(), Duration.ofSeconds(10));
        assertThat(createdKafka).anyMatch(msg -> msg.contains(bookingId.toString()));
    }

    private void awaitProcessedEvent(UUID eventId) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline)) {
            if (processedEventRepository.existsById(eventId)) {
                return;
            }
            Thread.sleep(150);
        }
        assertThat(processedEventRepository.existsById(eventId))
                .as("Expected Kafka event %s to be processed", eventId)
                .isTrue();
    }
}
