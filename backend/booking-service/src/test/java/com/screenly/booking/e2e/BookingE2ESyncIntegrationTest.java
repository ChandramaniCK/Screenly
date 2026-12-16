package com.screenly.booking.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.booking.ManualSchedulingTestConfig;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingRecoveryTask;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.entity.OutboxEvent;
import com.screenly.booking.entity.OutboxStatus;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.entity.RecoveryTaskType;
import com.screenly.booking.event.BookingOutboxRelay;
import com.screenly.booking.event.KafkaTopicConfig;
import com.screenly.booking.repository.BookingRecoveryTaskRepository;
import com.screenly.booking.repository.BookingRepository;
import com.screenly.booking.repository.OutboxEventRepository;
import com.screenly.booking.repository.ProcessedEventRepository;
import com.screenly.booking.service.impl.BookingExpirationScheduler;
import com.screenly.booking.service.impl.BookingRecoveryScheduler;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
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
 * End-to-end tests in SYNC_HTTP mode spanning real HTTP communication across:
 * Client -> ApiGateway -> UserService / EventCatalogService / BookingService -> EventCatalogService,
 * backed by PostgreSQL, Redis, Kafka, and a controlled Phase 4 Inventory HTTP test double.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Import(ManualSchedulingTestConfig.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class BookingE2ESyncIntegrationTest {

    private static final E2ETestEnvironment ENV = E2ETestEnvironment.getOrStart();
    private static final String CONSUMER_GROUP_ID = "booking-e2e-sync-" + UUID.randomUUID();

    @DynamicPropertySource
    static void registerDynamicProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", ENV::getBookingJdbcUrl);
        registry.add("spring.datasource.username", ENV::getDbUsername);
        registry.add("spring.datasource.password", ENV::getDbPassword);
        registry.add("spring.kafka.bootstrap-servers", ENV::getKafkaBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> CONSUMER_GROUP_ID);
        registry.add("screenly.catalog.base-url", ENV::getEventCatalogBaseUrl);
        registry.add("screenly.inventory.base-url", ENV::getInventoryBaseUrl);
        registry.add("screenly.inventory.reservation-mode", () -> "SYNC_HTTP");
        registry.add("screenly.internal-auth.secret", () -> E2ETestEnvironment.TEST_INTERNAL_AUTH_SECRET);
        registry.add("screenly.internal-auth.max-age-seconds", () -> "60");
        registry.add("screenly.internal-service-auth.secret", () -> E2ETestEnvironment.TEST_INTERNAL_SERVICE_SECRET);
        registry.add("screenly.internal-service-auth.max-age-seconds", () -> "60");
        registry.add("screenly.http.connect-timeout-ms", () -> "2000");
        registry.add("screenly.http.read-timeout-ms", () -> "1200");
        registry.add("screenly.booking.max-active-per-user", () -> "3");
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
    private BookingExpirationScheduler expirationScheduler;

    @Autowired
    private BookingRecoveryScheduler recoveryScheduler;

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
            ContainerTestUtils.waitForAssignment(container, 1);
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
    void fullHappyPathAcrossGatewayUserCatalogBookingOutboxAndKafka() throws Exception {
        E2ETestEnvironment.CatalogShowFixture show = ENV.createCatalogFixtureViaGateway(gatewayBaseUrl, adminToken);

        // Verify Event Catalog outbox published ShowCreatedEvent to Kafka and public catalog endpoints populate Redis
        List<String> showCreatedMessages = ENV.awaitTopicMessagesContaining(
                KafkaTopics.SHOW_CREATED, show.showId().toString(), Duration.ofSeconds(10));
        assertThat(showCreatedMessages).anyMatch(msg -> msg.contains(show.showId().toString()));

        HttpResponse<String> catalogShowsFirst = ENV.sendHttp(
                "GET", gatewayBaseUrl + "/api/catalog/events/" + show.eventId() + "/shows", null, Map.of());
        HttpResponse<String> catalogShowsSecond = ENV.sendHttp(
                "GET", gatewayBaseUrl + "/api/catalog/events/" + show.eventId() + "/shows", null, Map.of());
        assertThat(catalogShowsFirst.statusCode()).isEqualTo(200);
        assertThat(catalogShowsSecond.statusCode()).isEqualTo(200);

        String email = "customer-" + UUID.randomUUID() + "@screenly.dev";
        E2ETestEnvironment.RegisteredUser customer = ENV.registerUserViaGateway(
                gatewayBaseUrl, "E2E Customer", email, "StrongPass!2026");

        String correlationId = "e2e-happy-" + UUID.randomUUID();
        String createPayload = objectMapper.writeValueAsString(Map.of(
                "showId", show.showId(),
                "seatNumbers", List.of("a1", "B1")
        ));

        HttpResponse<String> createResponse = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                createPayload,
                Map.of(
                        "Authorization", "Bearer " + customer.accessToken(),
                        "Idempotency-Key", "happy-idem-1",
                        "X-Correlation-Id", correlationId
                )
        );
        assertThat(createResponse.statusCode()).isEqualTo(201);
        JsonNode createdRoot = objectMapper.readTree(createResponse.body());
        JsonNode createdData = createdRoot.path("data");
        UUID bookingId = UUID.fromString(createdData.path("id").asText());
        String bookingReference = createdData.path("bookingReference").asText();

        assertThat(createdRoot.path("success").asBoolean()).isTrue();
        assertThat(createdRoot.path("traceId").asText()).isEqualTo(correlationId);
        assertThat(createResponse.headers().firstValue("X-Correlation-Id")).contains(correlationId);
        assertThat(createdData.path("userId").asText()).isEqualTo(customer.userId().toString());
        assertThat(createdData.path("userEmail").asText()).isEqualTo(email);
        assertThat(createdData.path("status").asText()).isEqualTo("AWAITING_PAYMENT");
        // A1 (REGULAR 200.00 * 1.50 = 300.00) + B1 (PREMIUM 350.00 * 1.50 = 525.00) = 825.00
        assertThat(createdData.path("totalAmount").decimalValue()).isEqualByComparingTo("825.00");
        assertThat(createdData.path("seats")).hasSize(2);

        // Verify Inventory HTTP test double received exact request + headers
        List<ControlledInventoryTestDouble.RecordedRequest> reserveCalls =
                ENV.getInventoryDouble().getRequestsMatching("POST", "/api/inventory/reservations");
        assertThat(reserveCalls).hasSize(1);
        assertThat(reserveCalls.getFirst().idempotencyKey()).isEqualTo(bookingId.toString());
        assertThat(reserveCalls.getFirst().correlationId()).isEqualTo(correlationId);

        // Relay outbox and assert BookingCreatedEvent published without any ASYNC_EVENT reservation command
        outboxRelay.publishPendingEvents();
        List<OutboxEvent> outboxEvents = outboxFor(bookingId);
        assertThat(outboxEvents).hasSize(1);
        assertThat(outboxEvents.getFirst().getTopic()).isEqualTo(KafkaTopics.BOOKING_CREATED);
        assertThat(outboxEvents.getFirst().getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(outboxEvents).noneMatch(ev -> KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC.equals(ev.getTopic()));

        List<String> createdKafka = ENV.awaitTopicMessagesContaining(
                KafkaTopics.BOOKING_CREATED, bookingId.toString(), Duration.ofSeconds(10));
        assertThat(createdKafka).anyMatch(msg -> msg.contains(bookingId.toString()));

        // Verify list, get-by-id, and get-by-reference endpoints through Gateway return matching contract
        Map<String, String> authHeaders = Map.of("Authorization", "Bearer " + customer.accessToken());
        HttpResponse<String> listResponse = ENV.sendHttp("GET", gatewayBaseUrl + "/api/bookings?page=0&size=10", null, authHeaders);
        HttpResponse<String> getByIdResponse = ENV.sendHttp("GET", gatewayBaseUrl + "/api/bookings/" + bookingId, null, authHeaders);
        HttpResponse<String> getByRefResponse = ENV.sendHttp("GET", gatewayBaseUrl + "/api/bookings/reference/" + bookingReference, null, authHeaders);

        assertThat(listResponse.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(listResponse.body()).path("data").path("content").get(0).path("id").asText())
                .isEqualTo(bookingId.toString());
        assertThat(getByIdResponse.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(getByIdResponse.body()).path("data").path("totalAmount").decimalValue())
                .isEqualByComparingTo("825.00");
        assertThat(getByRefResponse.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(getByRefResponse.body()).path("data").path("bookingReference").asText())
                .isEqualTo(bookingReference);
    }

    @Test
    void enforcesGatewaySecurityTrustBoundaryRouteProtectionAndOwnership() throws Exception {
        E2ETestEnvironment.CatalogShowFixture show = ENV.createCatalogFixtureViaGateway(gatewayBaseUrl, adminToken);
        E2ETestEnvironment.RegisteredUser owner = ENV.registerUserViaGateway(
                gatewayBaseUrl, "Owner User", "owner-" + UUID.randomUUID() + "@screenly.dev", "StrongPass!2026");
        E2ETestEnvironment.RegisteredUser otherUser = ENV.registerUserViaGateway(
                gatewayBaseUrl, "Other User", "other-" + UUID.randomUUID() + "@screenly.dev", "StrongPass!2026");

        // 1. Direct request to booking-service with spoofed identity headers must fail with 401
        HttpResponse<String> directSpoof = ENV.sendHttp(
                "GET",
                "http://127.0.0.1:" + bookingPort + "/api/bookings",
                null,
                Map.of(
                        "X-User-Id", owner.userId().toString(),
                        "X-User-Role", "USER",
                        "X-User-Email", owner.email(),
                        "X-Internal-Auth", "v1:forged-signature"
                )
        );
        assertThat(directSpoof.statusCode()).isEqualTo(401);
        assertThat(directSpoof.body()).contains("INVALID_INTERNAL_AUTH");

        // 2. Spoofed headers through Gateway without JWT must still fail with 401
        HttpResponse<String> gatewayNoJwtSpoof = ENV.sendHttp(
                "GET",
                gatewayBaseUrl + "/api/bookings",
                null,
                Map.of("X-User-Id", owner.userId().toString(), "X-User-Role", "ADMIN")
        );
        assertThat(gatewayNoJwtSpoof.statusCode()).isEqualTo(401);

        // 3. Regular user cannot hit admin catalog routes or protected inventory routes/traversals
        HttpResponse<String> adminDenied = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/admin/catalog/cities",
                "{\"name\":\"Denied\",\"state\":\"KA\"}",
                Map.of("Authorization", "Bearer " + owner.accessToken())
        );
        assertThat(adminDenied.statusCode()).isEqualTo(403);

        HttpResponse<String> invBlocked = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/inventory/reservations",
                "{}",
                Map.of("Authorization", "Bearer " + owner.accessToken())
        );
        HttpResponse<String> invTraversalBlocked = ENV.sendHttp(
                "GET",
                gatewayBaseUrl + "/api/inventory/shows/../reservations/" + UUID.randomUUID(),
                null,
                Map.of("Authorization", "Bearer " + owner.accessToken())
        );
        HttpResponse<String> publicShowAvailability = ENV.sendHttp(
                "GET",
                gatewayBaseUrl + "/api/inventory/shows/" + show.showId() + "/seats",
                null,
                Map.of()
        );
        assertThat(invBlocked.statusCode()).isEqualTo(403);
        assertThat(invTraversalBlocked.statusCode()).isEqualTo(400);
        assertThat(publicShowAvailability.statusCode()).isEqualTo(200);

        // 4. Owner creates booking; non-owner receives 403; ADMIN can inspect it with 200
        HttpResponse<String> created = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("A1"))),
                Map.of("Authorization", "Bearer " + owner.accessToken(), "Idempotency-Key", "own-1")
        );
        assertThat(created.statusCode()).isEqualTo(201);
        JsonNode createdData = objectMapper.readTree(created.body()).path("data");
        String bookingId = createdData.path("id").asText();
        String bookingRef = createdData.path("bookingReference").asText();

        Map<String, String> otherHeaders = Map.of("Authorization", "Bearer " + otherUser.accessToken());
        assertThat(ENV.sendHttp("GET", gatewayBaseUrl + "/api/bookings/" + bookingId, null, otherHeaders).statusCode())
                .isEqualTo(403);
        assertThat(ENV.sendHttp("GET", gatewayBaseUrl + "/api/bookings/reference/" + bookingRef, null, otherHeaders).statusCode())
                .isEqualTo(403);
        assertThat(ENV.sendHttp("POST", gatewayBaseUrl + "/api/bookings/" + bookingId + "/cancel", "{}", otherHeaders).statusCode())
                .isEqualTo(403);

        Map<String, String> adminHeaders = Map.of("Authorization", "Bearer " + adminToken);
        assertThat(ENV.sendHttp("GET", gatewayBaseUrl + "/api/bookings/" + bookingId, null, adminHeaders).statusCode())
                .isEqualTo(200);
        assertThat(ENV.sendHttp("GET", gatewayBaseUrl + "/api/bookings/reference/" + bookingRef, null, adminHeaders).statusCode())
                .isEqualTo(200);
    }

    @Test
    void enforcesValidationIdempotencyMismatchAndActiveBookingQuotaThroughGateway() throws Exception {
        E2ETestEnvironment.CatalogShowFixture show = ENV.createCatalogFixtureViaGateway(gatewayBaseUrl, adminToken);
        E2ETestEnvironment.RegisteredUser customer = ENV.registerUserViaGateway(
                gatewayBaseUrl, "Quota User", "quota-" + UUID.randomUUID() + "@screenly.dev", "StrongPass!2026");
        Map<String, String> authHeaders = Map.of("Authorization", "Bearer " + customer.accessToken());

        // Validation errors against real Catalog & Booking controllers
        HttpResponse<String> invalidSeat = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("Z99"))),
                authHeaders
        );
        assertThat(invalidSeat.statusCode()).isEqualTo(400);
        assertThat(invalidSeat.body()).contains("INVALID_SEAT");

        HttpResponse<String> missingShow = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", UUID.randomUUID(), "seatNumbers", List.of("A1"))),
                authHeaders
        );
        assertThat(missingShow.statusCode()).isEqualTo(404);

        HttpResponse<String> badReference = ENV.sendHttp(
                "GET", gatewayBaseUrl + "/api/bookings/reference/bad!ref", null, authHeaders);
        assertThat(badReference.statusCode()).isEqualTo(400);

        // Idempotent replay vs payload mismatch
        String firstBody = objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("A1")));
        HttpResponse<String> first = ENV.sendHttp(
                "POST", gatewayBaseUrl + "/api/bookings", firstBody,
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "idem-k1"));
        HttpResponse<String> replay = ENV.sendHttp(
                "POST", gatewayBaseUrl + "/api/bookings", firstBody,
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "idem-k1"));
        HttpResponse<String> mismatch = ENV.sendHttp(
                "POST", gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("A2"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "idem-k1"));

        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(replay.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(replay.body()).path("data").path("id").asText())
                .isEqualTo(objectMapper.readTree(first.body()).path("data").path("id").asText());
        assertThat(mismatch.statusCode()).isEqualTo(409);
        assertThat(mismatch.body()).contains("IDEMPOTENCY_KEY_REUSED");

        // Create bookings 2 and 3 to reach active quota (3/3), verify 4th returns 429
        HttpResponse<String> second = ENV.sendHttp(
                "POST", gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("A2"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "idem-k2"));
        HttpResponse<String> third = ENV.sendHttp(
                "POST", gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("A3"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "idem-k3"));
        HttpResponse<String> fourthBlocked = ENV.sendHttp(
                "POST", gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("A4"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "idem-k4"));

        assertThat(second.statusCode()).isEqualTo(201);
        assertThat(third.statusCode()).isEqualTo(201);
        assertThat(fourthBlocked.statusCode()).isEqualTo(429);
        assertThat(fourthBlocked.body()).contains("ACTIVE_BOOKING_LIMIT_EXCEEDED");

        // Cancelling booking #1 releases quota slot so booking #4 succeeds
        String firstBookingId = objectMapper.readTree(first.body()).path("data").path("id").asText();
        HttpResponse<String> cancelFirst = ENV.sendHttp(
                "POST", gatewayBaseUrl + "/api/bookings/" + firstBookingId + "/cancel",
                "{\"reason\":\"Freeing slot\"}", authHeaders);
        assertThat(cancelFirst.statusCode()).isEqualTo(200);

        HttpResponse<String> fourthAfterCancel = ENV.sendHttp(
                "POST", gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("A4"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "idem-k4-after"));
        assertThat(fourthAfterCancel.statusCode()).isEqualTo(201);
    }

    @Test
    void handlesInventoryConflictTimeoutRecoveryAndTransientReleaseRetries() throws Exception {
        E2ETestEnvironment.CatalogShowFixture show = ENV.createCatalogFixtureViaGateway(gatewayBaseUrl, adminToken);
        E2ETestEnvironment.RegisteredUser customer = ENV.registerUserViaGateway(
                gatewayBaseUrl, "Recovery User", "rec-" + UUID.randomUUID() + "@screenly.dev", "StrongPass!2026");

        // 1. Inventory 409 conflict fails booking without outbox events
        ENV.getInventoryDouble().setReserveBehavior(ControlledInventoryTestDouble.ReserveBehavior.CONFLICT_409);
        HttpResponse<String> conflictResp = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("C1"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "inv-409")
        );
        assertThat(conflictResp.statusCode()).isEqualTo(409);
        Booking failedConflict = bookingRepository
                .findWithSeatsByUserIdAndIdempotencyKey(customer.userId(), "inv-409").orElseThrow();
        assertThat(failedConflict.getStatus()).isEqualTo(BookingStatus.FAILED);
        assertThat(outboxFor(failedConflict.getId())).isEmpty();

        // 2. Ambiguous Inventory timeout after seat lock -> 503 + FAILED + immediate compensation attempt;
        // simulate transient release failure first so durable SEAT_RELEASE retry completes via recoveryScheduler
        ENV.getInventoryDouble().setReserveBehavior(ControlledInventoryTestDouble.ReserveBehavior.TIMEOUT_AND_PERSIST_RESERVATION);
        ENV.getInventoryDouble().setTimeoutSleepMs(1900L);
        ENV.getInventoryDouble().failNextReleases(1);
        HttpResponse<String> timeoutResp = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("C2"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "inv-timeout")
        );
        assertThat(timeoutResp.statusCode()).isEqualTo(503);
        Booking failedTimeout = bookingRepository
                .findWithSeatsByUserIdAndIdempotencyKey(customer.userId(), "inv-timeout").orElseThrow();
        assertThat(failedTimeout.getStatus()).isEqualTo(BookingStatus.FAILED);
        assertThat(ENV.getInventoryDouble().getStoredReservation(failedTimeout.getId()).status()).isEqualTo("RESERVED");

        // Drive durable SEAT_RELEASE recovery (initially pending with next_attempt_at soon)
        jdbcTemplate.update(
                "UPDATE booking_recovery_tasks SET next_attempt_at = ? WHERE booking_id = ?",
                Timestamp.from(Instant.now().minusSeconds(10)), failedTimeout.getId()
        );
        recoveryScheduler.processDueRecoveryTasks();
        BookingRecoveryTask timeoutReleaseTask = recoveryTaskRepository
                .findByBookingIdAndTaskType(failedTimeout.getId(), RecoveryTaskType.SEAT_RELEASE).orElseThrow();
        assertThat(timeoutReleaseTask.getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(ENV.getInventoryDouble().getStoredReservation(failedTimeout.getId()).status()).isEqualTo("RELEASED");

        // 3. Cancellation with transient 503 release failure -> durable retry succeeds & BookingCancelledEvent emitted
        ENV.getInventoryDouble().setReserveBehavior(ControlledInventoryTestDouble.ReserveBehavior.SUCCEED);
        HttpResponse<String> okBooking = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("D1"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "cancel-retry")
        );
        assertThat(okBooking.statusCode()).isEqualTo(201);
        UUID cancelBookingId = UUID.fromString(objectMapper.readTree(okBooking.body()).path("data").path("id").asText());

        ENV.getInventoryDouble().failNextReleases(1);
        HttpResponse<String> cancelResp = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings/" + cancelBookingId + "/cancel",
                "{\"reason\":\"Changed plans\"}",
                Map.of("Authorization", "Bearer " + customer.accessToken())
        );
        assertThat(cancelResp.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(cancelResp.body()).path("data").path("status").asText()).isEqualTo("CANCELLED");

        BookingRecoveryTask afterFirstFailure = recoveryTaskRepository
                .findByBookingIdAndTaskType(cancelBookingId, RecoveryTaskType.SEAT_RELEASE).orElseThrow();
        assertThat(afterFirstFailure.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(afterFirstFailure.getRetryCount()).isEqualTo(1);
        assertThat(afterFirstFailure.getLastError()).isNotBlank();

        jdbcTemplate.update(
                "UPDATE booking_recovery_tasks SET next_attempt_at = ? WHERE booking_id = ?",
                Timestamp.from(Instant.now().minusSeconds(10)), cancelBookingId
        );
        recoveryScheduler.processDueRecoveryTasks();
        BookingRecoveryTask afterRetrySuccess = recoveryTaskRepository
                .findByBookingIdAndTaskType(cancelBookingId, RecoveryTaskType.SEAT_RELEASE).orElseThrow();
        assertThat(afterRetrySuccess.getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(ENV.getInventoryDouble().getStoredReservation(cancelBookingId).status()).isEqualTo("RELEASED");

        outboxRelay.publishPendingEvents();
        List<String> cancelledKafka = ENV.awaitTopicMessagesContaining(
                KafkaTopics.BOOKING_CANCELLED, cancelBookingId.toString(), Duration.ofSeconds(10));
        assertThat(cancelledKafka).anyMatch(msg -> msg.contains(cancelBookingId.toString()));
    }

    @Test
    void expiresOverdueBookingReleasesSeatsAndBlocksLateReservationResurrection() throws Exception {
        E2ETestEnvironment.CatalogShowFixture show = ENV.createCatalogFixtureViaGateway(gatewayBaseUrl, adminToken);
        E2ETestEnvironment.RegisteredUser customer = ENV.registerUserViaGateway(
                gatewayBaseUrl, "Expiry User", "exp-" + UUID.randomUUID() + "@screenly.dev", "StrongPass!2026");

        HttpResponse<String> created = ENV.sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", show.showId(), "seatNumbers", List.of("D2"))),
                Map.of("Authorization", "Bearer " + customer.accessToken(), "Idempotency-Key", "exp-1")
        );
        assertThat(created.statusCode()).isEqualTo(201);
        UUID bookingId = UUID.fromString(objectMapper.readTree(created.body()).path("data").path("id").asText());

        jdbcTemplate.update(
                "UPDATE bookings SET expires_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(30)), bookingId
        );
        expirationScheduler.expireOverdueBookings();
        outboxRelay.publishPendingEvents();

        Booking expired = bookingRepository.findById(bookingId).orElseThrow();
        assertThat(expired.getStatus()).isEqualTo(BookingStatus.EXPIRED);
        assertThat(expired.getExpiredAt()).isNotNull();
        assertThat(ENV.getInventoryDouble().getStoredReservation(bookingId).status()).isEqualTo("RELEASED");
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(bookingId, RecoveryTaskType.SEAT_RELEASE))
                .get()
                .extracting(BookingRecoveryTask::getStatus)
                .isEqualTo(RecoveryTaskStatus.SUCCEEDED);

        List<String> expiredKafka = ENV.awaitTopicMessagesContaining(
                KafkaTopics.BOOKING_EXPIRED, bookingId.toString(), Duration.ofSeconds(10));
        assertThat(expiredKafka).anyMatch(msg -> msg.contains(bookingId.toString()));

        // Late SeatsReservedEvent on Kafka must not resurrect EXPIRED booking
        UUID lateEventId = UUID.randomUUID();
        EventEnvelope<SeatsReservedEvent> lateEnvelope = new EventEnvelope<>(
                lateEventId,
                "SeatsReservedEvent",
                "e2e-late-expiry",
                Instant.now(),
                "inventory-test-double",
                new SeatsReservedEvent(
                        bookingId,
                        expired.getBookingReference(),
                        customer.userId(),
                        customer.email(),
                        show.showId(),
                        List.of("D2"),
                        new BigDecimal("750.00"),
                        "INR",
                        Instant.now().plusSeconds(300)
                )
        );
        ENV.publishKafkaMessage(
                KafkaTopics.SEATS_RESERVED,
                bookingId.toString(),
                objectMapper.writeValueAsString(lateEnvelope)
        );

        Instant deadline = Instant.now().plusSeconds(10);
        while (Instant.now().isBefore(deadline) && !processedEventRepository.existsById(lateEventId)) {
            Thread.sleep(150);
        }
        assertThat(processedEventRepository.existsById(lateEventId)).isTrue();
        assertThat(bookingRepository.findById(bookingId).orElseThrow().getStatus()).isEqualTo(BookingStatus.EXPIRED);
    }

    private List<OutboxEvent> outboxFor(UUID bookingId) {
        return outboxEventRepository.findAll().stream()
                .filter(ev -> bookingId.toString().equals(ev.getAggregateId()))
                .toList();
    }
}
