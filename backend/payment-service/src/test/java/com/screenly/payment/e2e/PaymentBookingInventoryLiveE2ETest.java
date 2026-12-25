package com.screenly.payment.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.security.InternalServiceAssertionService;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.payment.config.PaymentCallbackSignatureService;
import com.screenly.payment.controller.PaymentCallbackController;
import com.screenly.payment.dto.request.ProviderCallbackRequest;
import com.screenly.payment.entity.PaymentExpectationStatus;
import com.screenly.payment.entity.PaymentStatus;
import com.screenly.payment.entity.Refund;
import com.screenly.payment.entity.RefundStatus;
import com.screenly.payment.event.KafkaTopicConfig;
import com.screenly.payment.repository.OutboxEventRepository;
import com.screenly.payment.repository.PaymentExpectationRepository;
import com.screenly.payment.repository.PaymentRepository;
import com.screenly.payment.repository.RefundRepository;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Live 6-service E2E integration test spanning Client -> ApiGateway -> UserService / EventCatalogService /
 * BookingService <-> SeatInventoryService <-> PaymentService over real HTTP, PostgreSQL 16, Redis 7, and Kafka.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class PaymentBookingInventoryLiveE2ETest {

    private static final String JWT_SECRET =
            "screenly-pay-e2e-jwt-secret-key-minimum-64-characters-0123456789abcdef";
    private static final String INTERNAL_AUTH_SECRET =
            "screenly-pay-e2e-internal-auth-secret-minimum-32-chars!!";
    private static final String INTERNAL_SERVICE_SECRET =
            "screenly-pay-e2e-internal-service-secret-min-32-chars!!";
    private static final String PAYMENT_CALLBACK_SECRET =
            "screenly-pay-e2e-callback-secret-minimum-32-chars!!";
    private static final String ADMIN_EMAIL = "admin@screenly.dev";
    private static final String ADMIN_PASSWORD = "LiveAdminPassword!2026";

    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("screenly_payments")
            .withUsername("screenly")
            .withPassword("screenly_pay_e2e_pw");

    private static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    private static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"));

    private static final PaymentServiceProcessRunner USER_SERVICE;
    private static final PaymentServiceProcessRunner CATALOG_SERVICE;
    private static final PaymentServiceProcessRunner INVENTORY_SERVICE;
    private static final PaymentServiceProcessRunner BOOKING_SERVICE;

    static {
        POSTGRES.start();
        REDIS.start();
        KAFKA.start();

        try (AdminClient admin = AdminClient.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new NewTopic(KafkaTopics.PAYMENT_SUCCESS, 3, (short) 1),
                    new NewTopic(KafkaTopics.PAYMENT_FAILED, 3, (short) 1),
                    new NewTopic(KafkaTopicConfig.PAYMENT_REFUNDED_TOPIC, 3, (short) 1),
                    new NewTopic(KafkaTopics.BOOKING_CREATED, 3, (short) 1),
                    new NewTopic(KafkaTopics.BOOKING_CANCELLED, 3, (short) 1),
                    new NewTopic(KafkaTopics.BOOKING_EXPIRED, 3, (short) 1),
                    new NewTopic(KafkaTopics.SEATS_EXPIRED, 3, (short) 1)
            )).all().get(30, java.util.concurrent.TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed pre-creating live E2E Kafka topics", ex);
        }

        try (Connection conn = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE screenly_users");
            stmt.execute("CREATE DATABASE screenly_catalog");
            stmt.execute("CREATE DATABASE screenly_inventory");
            stmt.execute("CREATE DATABASE screenly_bookings");
        } catch (Exception ex) {
            throw new IllegalStateException("Failed initializing live E2E databases", ex);
        }

        String dbHost = POSTGRES.getHost();
        String dbPort = String.valueOf(POSTGRES.getMappedPort(5432));

        USER_SERVICE = PaymentServiceProcessRunner.start(
                "user-service",
                "com.screenly.user.UserServiceApplication",
                Map.ofEntries(
                        Map.entry("DB_HOST", dbHost),
                        Map.entry("DB_PORT", dbPort),
                        Map.entry("DB_NAME", "screenly_users"),
                        Map.entry("DB_USER", POSTGRES.getUsername()),
                        Map.entry("DB_PASSWORD", POSTGRES.getPassword()),
                        Map.entry("SCREENLY_JWT_SECRET", JWT_SECRET),
                        Map.entry("SCREENLY_JWT_EXPIRATION_MS", "86400000"),
                        Map.entry("SCREENLY_ADMIN_SEED_ENABLED", "true"),
                        Map.entry("SCREENLY_ADMIN_EMAIL", ADMIN_EMAIL),
                        Map.entry("SCREENLY_ADMIN_PASSWORD", ADMIN_PASSWORD)
                )
        );

        CATALOG_SERVICE = PaymentServiceProcessRunner.start(
                "event-catalog-service",
                "com.screenly.catalog.EventCatalogServiceApplication",
                Map.ofEntries(
                        Map.entry("DB_HOST", dbHost),
                        Map.entry("DB_PORT", dbPort),
                        Map.entry("DB_NAME", "screenly_catalog"),
                        Map.entry("DB_USER", POSTGRES.getUsername()),
                        Map.entry("DB_PASSWORD", POSTGRES.getPassword()),
                        Map.entry("REDIS_HOST", REDIS.getHost()),
                        Map.entry("REDIS_PORT", String.valueOf(REDIS.getMappedPort(6379))),
                        Map.entry("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers()),
                        Map.entry("SCREENLY_CATALOG_SEED_ENABLED", "false")
                )
        );

        INVENTORY_SERVICE = PaymentServiceProcessRunner.start(
                "seat-inventory-service",
                "com.screenly.inventory.SeatInventoryServiceApplication",
                Map.ofEntries(
                        Map.entry("DB_HOST", dbHost),
                        Map.entry("DB_PORT", dbPort),
                        Map.entry("DB_NAME", "screenly_inventory"),
                        Map.entry("DB_USER", POSTGRES.getUsername()),
                        Map.entry("DB_PASSWORD", POSTGRES.getPassword()),
                        Map.entry("REDIS_HOST", REDIS.getHost()),
                        Map.entry("REDIS_PORT", String.valueOf(REDIS.getMappedPort(6379))),
                        Map.entry("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers()),
                        Map.entry("SPRING_KAFKA_CONSUMER_GROUP_ID", "inv-pay-e2e-" + UUID.randomUUID()),
                        Map.entry("CATALOG_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("CATALOG_SERVICE_PORT", String.valueOf(CATALOG_SERVICE.getPort())),
                        Map.entry("SCREENLY_INTERNAL_AUTH_SECRET", INTERNAL_AUTH_SECRET),
                        Map.entry("SCREENLY_INTERNAL_SERVICE_SECRET", INTERNAL_SERVICE_SECRET),
                        Map.entry("SCREENLY_SCHEDULING_ENABLED", "true"),
                        Map.entry("SCREENLY_INVENTORY_EXPIRY_POLL_INTERVAL_MS", "500"),
                        Map.entry("SCREENLY_OUTBOX_POLL_INTERVAL_MS", "500")
                )
        );

        BOOKING_SERVICE = PaymentServiceProcessRunner.start(
                "booking-service",
                "com.screenly.booking.BookingServiceApplication",
                Map.ofEntries(
                        Map.entry("DB_HOST", dbHost),
                        Map.entry("DB_PORT", dbPort),
                        Map.entry("DB_NAME", "screenly_bookings"),
                        Map.entry("DB_USER", POSTGRES.getUsername()),
                        Map.entry("DB_PASSWORD", POSTGRES.getPassword()),
                        Map.entry("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers()),
                        Map.entry("SPRING_KAFKA_CONSUMER_GROUP_ID", "booking-pay-e2e-" + UUID.randomUUID()),
                        Map.entry("CATALOG_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("CATALOG_SERVICE_PORT", String.valueOf(CATALOG_SERVICE.getPort())),
                        Map.entry("INVENTORY_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("INVENTORY_SERVICE_PORT", String.valueOf(INVENTORY_SERVICE.getPort())),
                        Map.entry("INVENTORY_RESERVATION_MODE", "SYNC_HTTP"),
                        Map.entry("SCREENLY_INTERNAL_AUTH_SECRET", INTERNAL_AUTH_SECRET),
                        Map.entry("SCREENLY_INTERNAL_SERVICE_SECRET", INTERNAL_SERVICE_SECRET),
                        Map.entry("SCREENLY_SCHEDULING_ENABLED", "true"),
                        Map.entry("SCREENLY_BOOKING_EXPIRY_POLL_INTERVAL_MS", "500"),
                        Map.entry("SCREENLY_BOOKING_RECOVERY_POLL_INTERVAL_MS", "500"),
                        Map.entry("SCREENLY_OUTBOX_POLL_INTERVAL_MS", "500")
                )
        );
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.consumer.group-id", () -> "payment-live-e2e-" + UUID.randomUUID());
        registry.add("spring.kafka.listener.auto-startup", () -> "true");
        registry.add("screenly.scheduling.enabled", () -> "true");
        registry.add("screenly.outbox.poll-interval-ms", () -> "400");
        registry.add("screenly.payment.refund.poll-interval-ms", () -> "400");
        registry.add("screenly.payment.reconcile.poll-interval-ms", () -> "400");
        registry.add("screenly.payment.callback-secret", () -> PAYMENT_CALLBACK_SECRET);
        registry.add("screenly.payment.simulated.allow-test-directives", () -> "true");
        registry.add("screenly.internal-auth.secret", () -> INTERNAL_AUTH_SECRET);
        registry.add("screenly.internal-service-auth.secret", () -> INTERNAL_SERVICE_SECRET);
    }

    @LocalServerPort
    private int paymentPort;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @Autowired
    private PaymentExpectationRepository expectationRepository;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private RefundRepository refundRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private InternalServiceAssertionService serviceAssertionService;

    @Autowired
    private PaymentCallbackSignatureService callbackSignatureService;

    private final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private PaymentServiceProcessRunner apiGateway;
    private String gatewayBaseUrl;
    private String adminToken;

    @BeforeAll
    void startGateway() throws Exception {
        for (MessageListenerContainer container : kafkaListenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, 3);
        }

        apiGateway = PaymentServiceProcessRunner.start(
                "api-gateway",
                "com.screenly.gateway.ApiGatewayApplication",
                Map.ofEntries(
                        Map.entry("USER_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("USER_SERVICE_PORT", String.valueOf(USER_SERVICE.getPort())),
                        Map.entry("CATALOG_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("CATALOG_SERVICE_PORT", String.valueOf(CATALOG_SERVICE.getPort())),
                        Map.entry("BOOKING_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("BOOKING_SERVICE_PORT", String.valueOf(BOOKING_SERVICE.getPort())),
                        Map.entry("INVENTORY_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("INVENTORY_SERVICE_PORT", String.valueOf(INVENTORY_SERVICE.getPort())),
                        Map.entry("PAYMENT_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("PAYMENT_SERVICE_PORT", String.valueOf(paymentPort)),
                        Map.entry("SCREENLY_JWT_SECRET", JWT_SECRET),
                        Map.entry("SCREENLY_INTERNAL_AUTH_SECRET", INTERNAL_AUTH_SECRET)
                )
        );
        gatewayBaseUrl = apiGateway.getBaseUrl();
        adminToken = loginAdmin();
    }

    @AfterAll
    void stopAll() {
        closeQuietly(apiGateway);
        closeQuietly(BOOKING_SERVICE);
        closeQuietly(INVENTORY_SERVICE);
        closeQuietly(CATALOG_SERVICE);
        closeQuietly(USER_SERVICE);
        KAFKA.stop();
        REDIS.stop();
        POSTGRES.stop();
    }

    @Test
    void liveEndToEndBookingPaymentConfirmationFailureAndAutoRefundFlows() throws Exception {
        UUID showId = createShowViaGateway();
        awaitCondition(Duration.ofSeconds(20), () ->
                sendHttp("GET", gatewayBaseUrl + "/api/inventory/shows/" + showId + "/seats",
                        null, Map.of()).statusCode() == 200);

        RegisteredUser user1 = registerUser("Pay User One", "pay-e2e-1-" + UUID.randomUUID() + "@screenly.dev");
        RegisteredUser user2 = registerUser("Pay User Two", "pay-e2e-2-" + UUID.randomUUID() + "@screenly.dev");

        // Internal payment and callback routes are blocked directly at api-gateway (403) even without JWT or with ADMIN JWT
        UUID randomBooking = UUID.randomUUID();
        assertThat(sendHttp("GET", gatewayBaseUrl + "/api/payments/internal/bookings/" + randomBooking,
                null, Map.of()).statusCode()).isEqualTo(403);
        assertThat(sendHttp("GET", gatewayBaseUrl + "/api/payments/internal/bookings/" + randomBooking,
                null, Map.of("Authorization", "Bearer " + adminToken)).statusCode()).isEqualTo(403);
        assertThat(sendHttp("POST", gatewayBaseUrl + "/api/payments/callbacks/provider",
                "{}", Map.of()).statusCode()).isEqualTo(403);
        assertThat(sendHttp("POST", gatewayBaseUrl + "/api/payments/callbacks/provider",
                "{}", Map.of("Authorization", "Bearer " + adminToken)).statusCode()).isEqualTo(403);

        // 1. Happy Path: Book [A1, A2] -> Pay SUCCEEDED -> Booking CONFIRMED -> Inventory seats BOOKED
        HttpResponse<String> booking1Resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", showId, "seatNumbers", List.of("A1", "A2"))),
                Map.of("Authorization", "Bearer " + user1.accessToken(), "Idempotency-Key", "b1-" + UUID.randomUUID())
        );
        assertThat(booking1Resp.statusCode()).isEqualTo(201);
        UUID booking1Id = UUID.fromString(objectMapper.readTree(booking1Resp.body()).path("data").path("id").asText());

        // Wait for BookingCreatedEvent projection in payment-service
        awaitCondition(Duration.ofSeconds(20), () -> expectationRepository.findById(booking1Id)
                .map(e -> e.getStatus() == PaymentExpectationStatus.OPEN).orElse(false));

        HttpResponse<String> pay1Resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/payments",
                objectMapper.writeValueAsString(Map.of("bookingId", booking1Id, "paymentMethod", "CARD")),
                Map.of("Authorization", "Bearer " + user1.accessToken(), "Idempotency-Key", "p1-" + UUID.randomUUID())
        );
        assertThat(pay1Resp.statusCode()).isEqualTo(201);
        assertThat(objectMapper.readTree(pay1Resp.body()).path("data").path("status").asText()).isEqualTo("SUCCEEDED");

        // Wait for BookingService to confirm seats & transition booking to CONFIRMED
        try {
            awaitCondition(Duration.ofSeconds(40), () -> {
                HttpResponse<String> bGet = sendHttp("GET", gatewayBaseUrl + "/api/bookings/" + booking1Id,
                        null, Map.of("Authorization", "Bearer " + user1.accessToken()));
                return bGet.statusCode() == 200
                        && "CONFIRMED".equals(objectMapper.readTree(bGet.body()).path("data").path("status").asText());
            });
        } catch (AssertionError err) {
            HttpResponse<String> lastBooking = sendHttp("GET", gatewayBaseUrl + "/api/bookings/" + booking1Id,
                    null, Map.of("Authorization", "Bearer " + user1.accessToken()));
            throw new AssertionError("Booking " + booking1Id + " did not reach CONFIRMED; status="
                    + lastBooking.statusCode() + " body=" + lastBooking.body()
                    + "\nPayment outbox=" + outboxEventRepository.findAll().stream()
                    .map(o -> o.getEventType() + ":" + o.getStatus() + ":" + o.getRetryCount() + ":" + o.getLastError())
                    .toList()
                    + "\n--- BOOKING_SERVICE LOGS ---\n" + BOOKING_SERVICE.getRecentLogs()
                    + "\n--- INVENTORY_SERVICE LOGS ---\n" + INVENTORY_SERVICE.getRecentLogs(), err);
        }

        HttpResponse<String> seatsAfterConfirm = sendHttp(
                "GET", gatewayBaseUrl + "/api/inventory/shows/" + showId + "/seats", null, Map.of());
        JsonNode seatMap1 = objectMapper.readTree(seatsAfterConfirm.body()).path("data");
        assertThat(seatMap1.path("bookedSeats").asLong()).isEqualTo(2L);

        // 2. Payment Decline Path: Book [B1] -> Pay DECLINE -> PaymentFailedEvent -> Booking CANCELLED & seat AVAILABLE
        HttpResponse<String> booking2Resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", showId, "seatNumbers", List.of("B1"))),
                Map.of("Authorization", "Bearer " + user2.accessToken(), "Idempotency-Key", "b2-" + UUID.randomUUID())
        );
        assertThat(booking2Resp.statusCode()).isEqualTo(201);
        UUID booking2Id = UUID.fromString(objectMapper.readTree(booking2Resp.body()).path("data").path("id").asText());

        awaitCondition(Duration.ofSeconds(20), () -> expectationRepository.findById(booking2Id)
                .map(e -> e.getStatus() == PaymentExpectationStatus.OPEN).orElse(false));

        HttpResponse<String> pay2Resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/payments",
                objectMapper.writeValueAsString(Map.of(
                        "bookingId", booking2Id,
                        "paymentMethod", "UPI",
                        "simulationScenario", "DECLINE"
                )),
                Map.of("Authorization", "Bearer " + user2.accessToken(), "Idempotency-Key", "p2-" + UUID.randomUUID())
        );
        assertThat(pay2Resp.statusCode()).isEqualTo(201);
        assertThat(objectMapper.readTree(pay2Resp.body()).path("data").path("status").asText()).isEqualTo("FAILED");

        awaitCondition(Duration.ofSeconds(40), () -> {
            HttpResponse<String> bGet = sendHttp("GET", gatewayBaseUrl + "/api/bookings/" + booking2Id,
                    null, Map.of("Authorization", "Bearer " + user2.accessToken()));
            return bGet.statusCode() == 200
                    && "CANCELLED".equals(objectMapper.readTree(bGet.body()).path("data").path("status").asText());
        });
        awaitCondition(Duration.ofSeconds(40), () -> {
            HttpResponse<String> seats = sendHttp(
                    "GET", gatewayBaseUrl + "/api/inventory/shows/" + showId + "/seats", null, Map.of());
            return objectMapper.readTree(seats.body()).path("data").path("lockedSeats").asLong() == 0L;
        });

        // 3. Cancellation-after-expectation Path: Book [B2] -> Cancel via Gateway -> Payment attempts get 409 BOOKING_CANCELLED
        HttpResponse<String> booking3Resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", showId, "seatNumbers", List.of("B2"))),
                Map.of("Authorization", "Bearer " + user2.accessToken(), "Idempotency-Key", "b3-" + UUID.randomUUID())
        );
        assertThat(booking3Resp.statusCode()).isEqualTo(201);
        UUID booking3Id = UUID.fromString(objectMapper.readTree(booking3Resp.body()).path("data").path("id").asText());
        awaitCondition(Duration.ofSeconds(20), () -> expectationRepository.findById(booking3Id).isPresent());

        assertThat(sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings/" + booking3Id + "/cancel",
                objectMapper.writeValueAsString(Map.of("reason", "Changed plans")),
                Map.of("Authorization", "Bearer " + user2.accessToken())
        ).statusCode()).isEqualTo(200);

        awaitCondition(Duration.ofSeconds(20), () -> expectationRepository.findById(booking3Id)
                .map(e -> e.getStatus() == PaymentExpectationStatus.CANCELLED).orElse(false));

        HttpResponse<String> cancelledPayAttempt = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/payments",
                objectMapper.writeValueAsString(Map.of("bookingId", booking3Id, "paymentMethod", "CARD")),
                Map.of("Authorization", "Bearer " + user2.accessToken(), "Idempotency-Key", "p3-" + UUID.randomUUID())
        );
        assertThat(cancelledPayAttempt.statusCode()).isEqualTo(409);
        assertThat(paymentRepository.findByBookingId(booking3Id)).isEmpty();

        // 4. Live Auto-Refund Path: Book [B3] -> Pay ASYNC_PENDING (202 PROCESSING) -> Cancel Booking via Gateway
        //    -> Signed provider callback arrives SUCCEEDED -> Durable auto-refund succeeds, Booking stays CANCELLED
        HttpResponse<String> booking4Resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", showId, "seatNumbers", List.of("B3"))),
                Map.of("Authorization", "Bearer " + user2.accessToken(), "Idempotency-Key", "b4-" + UUID.randomUUID())
        );
        assertThat(booking4Resp.statusCode()).isEqualTo(201);
        UUID booking4Id = UUID.fromString(objectMapper.readTree(booking4Resp.body()).path("data").path("id").asText());
        awaitCondition(Duration.ofSeconds(20), () -> expectationRepository.findById(booking4Id)
                .map(e -> e.getStatus() == PaymentExpectationStatus.OPEN).orElse(false));

        HttpResponse<String> pay4Resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/payments",
                objectMapper.writeValueAsString(Map.of(
                        "bookingId", booking4Id,
                        "paymentMethod", "CARD",
                        "simulationScenario", "ASYNC_PENDING"
                )),
                Map.of("Authorization", "Bearer " + user2.accessToken(), "Idempotency-Key", "p4-" + UUID.randomUUID())
        );
        assertThat(pay4Resp.statusCode()).isEqualTo(202);
        JsonNode pay4Data = objectMapper.readTree(pay4Resp.body()).path("data");
        String providerPayId4 = pay4Data.path("providerPaymentId").asText();
        BigDecimal pay4Amount = pay4Data.path("amount").decimalValue().setScale(2, java.math.RoundingMode.HALF_UP);
        String pay4Currency = pay4Data.path("currency").asText();

        assertThat(sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings/" + booking4Id + "/cancel",
                objectMapper.writeValueAsString(Map.of("reason", "Race before callback")),
                Map.of("Authorization", "Bearer " + user2.accessToken())
        ).statusCode()).isEqualTo(200);

        awaitCondition(Duration.ofSeconds(20), () -> expectationRepository.findById(booking4Id)
                .map(e -> e.getStatus() == PaymentExpectationStatus.CANCELLED).orElse(false));

        long cbTs = Instant.now().getEpochSecond();
        String cbId = "live-cb-auto-refund-" + UUID.randomUUID();
        ProviderCallbackRequest cb4 = new ProviderCallbackRequest(
                cbId, providerPayId4, booking4Id, "SUCCEEDED", "TXN-LIVE-REF-" + UUID.randomUUID().toString().substring(0, 8),
                pay4Amount, pay4Currency, null, Instant.now()
        );
        String cbSig = callbackSignatureService.sign(
                cb4.callbackId(), cb4.providerPaymentId(), cb4.bookingId(),
                cb4.status(), cb4.amount(), cb4.currency(), cbTs
        );
        String cbPath = "/api/payments/callbacks/provider";
        String serviceAuth = serviceAssertionService.sign("webhook-relay", "POST", cbPath);
        HttpResponse<String> cbResp = sendHttp(
                "POST",
                "http://127.0.0.1:" + paymentPort + cbPath,
                objectMapper.writeValueAsString(cb4),
                Map.of(
                        SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, serviceAuth,
                        SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "webhook-relay",
                        PaymentCallbackController.HEADER_PROVIDER_SIGNATURE, cbSig,
                        PaymentCallbackController.HEADER_PROVIDER_TIMESTAMP, String.valueOf(cbTs)
                )
        );
        assertThat(cbResp.statusCode())
                .withFailMessage(() -> "Expected 200 from live callback but got " + cbResp.statusCode() + ": " + cbResp.body())
                .isEqualTo(200);
        assertThat(objectMapper.readTree(cbResp.body()).path("data").path("status").asText()).isEqualTo("SUCCEEDED");

        awaitCondition(Duration.ofSeconds(40), () -> refundRepository.findByBookingId(booking4Id)
                .filter(r -> r.getStatus() == RefundStatus.SUCCEEDED).isPresent());
        Refund completedRefund4 = refundRepository.findByBookingId(booking4Id).orElseThrow();
        assertThat(completedRefund4.getAmount()).isEqualByComparingTo(pay4Amount);
        assertThat(completedRefund4.getRefundReference()).startsWith("REF-");
        assertThat(paymentRepository.findByBookingId(booking4Id).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.SUCCEEDED);

        HttpResponse<String> booking4After = sendHttp(
                "GET",
                gatewayBaseUrl + "/api/bookings/" + booking4Id,
                null,
                Map.of("Authorization", "Bearer " + user2.accessToken())
        );
        assertThat(booking4After.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(booking4After.body()).path("data").path("status").asText()).isEqualTo("CANCELLED");

        HttpResponse<String> seatsFinal = sendHttp(
                "GET", gatewayBaseUrl + "/api/inventory/shows/" + showId + "/seats", null, Map.of());
        assertThat(objectMapper.readTree(seatsFinal.body()).path("data").path("bookedSeats").asLong()).isEqualTo(2L);
    }

    private UUID createShowViaGateway() throws Exception {
        String cityName = "PayCity-" + UUID.randomUUID().toString().substring(0, 6);
        JsonNode cityResp = postAdmin("/api/admin/catalog/cities",
                Map.of("name", cityName, "state", "KA"));
        UUID cityId = UUID.fromString(cityResp.path("data").path("id").asText());

        JsonNode venueResp = postAdmin("/api/admin/catalog/venues",
                Map.of("cityId", cityId, "name", "Screenly Pay Arena", "address", "100 Main St"));
        UUID venueId = UUID.fromString(venueResp.path("data").path("id").asText());

        JsonNode screenResp = postAdmin("/api/admin/catalog/screens", Map.of(
                "venueId", venueId,
                "name", "Screen 1",
                "rows", 2,
                "seatsPerRow", 4,
                "regularPrice", new BigDecimal("250.00"),
                "premiumPrice", new BigDecimal("350.00"),
                "vipPrice", new BigDecimal("500.00")
        ));
        UUID screenId = UUID.fromString(screenResp.path("data").path("id").asText());

        JsonNode eventResp = postAdmin("/api/admin/catalog/events", Map.of(
                "title", "Live E2E Movie",
                "category", "MOVIE",
                "description", "End-to-end payment flow test",
                "language", "English",
                "durationMinutes", 120,
                "ageRating", "PG-13",
                "basePrice", new BigDecimal("250.00")
        ));
        UUID eventId = UUID.fromString(eventResp.path("data").path("id").asText());

        Instant startTime = Instant.now().plus(2, ChronoUnit.DAYS).truncatedTo(ChronoUnit.MINUTES);
        JsonNode showResp = postAdmin("/api/admin/catalog/shows", Map.of(
                "eventId", eventId,
                "screenId", screenId,
                "startTime", startTime.toString(),
                "priceMultiplier", new BigDecimal("1.00")
        ));
        return UUID.fromString(showResp.path("data").path("id").asText());
    }

    private JsonNode postAdmin(String path, Map<String, Object> body) throws Exception {
        HttpResponse<String> resp = sendHttp(
                "POST",
                gatewayBaseUrl + path,
                objectMapper.writeValueAsString(body),
                Map.of("Authorization", "Bearer " + adminToken)
        );
        assertThat(resp.statusCode()).isBetween(200, 201);
        return objectMapper.readTree(resp.body());
    }

    private String loginAdmin() throws Exception {
        HttpResponse<String> resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/auth/login",
                objectMapper.writeValueAsString(Map.of("email", ADMIN_EMAIL, "password", ADMIN_PASSWORD)),
                Map.of()
        );
        assertThat(resp.statusCode()).isEqualTo(200);
        return objectMapper.readTree(resp.body()).path("data").path("accessToken").asText();
    }

    private RegisteredUser registerUser(String name, String email) throws Exception {
        HttpResponse<String> resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/auth/register",
                objectMapper.writeValueAsString(Map.of(
                        "fullName", name,
                        "email", email,
                        "password", "StrongPassword!123"
                )),
                Map.of()
        );
        assertThat(resp.statusCode()).isEqualTo(201);
        JsonNode data = objectMapper.readTree(resp.body()).path("data");
        return new RegisteredUser(
                UUID.fromString(data.path("user").path("id").asText()),
                data.path("accessToken").asText()
        );
    }

    private HttpResponse<String> sendHttp(
            String method,
            String url,
            String body,
            Map<String, String> headers
    ) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(10));
        if (body != null) {
            builder.header("Content-Type", "application/json");
            builder.method(method, HttpRequest.BodyPublishers.ofString(body));
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        headers.forEach(builder::header);
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private void awaitCondition(Duration timeout, ThrowingBooleanSupplier check) throws Exception {
        Instant deadline = Instant.now().plus(timeout);
        Throwable lastError = null;
        while (Instant.now().isBefore(deadline)) {
            try {
                if (check.getAsBoolean()) {
                    return;
                }
            } catch (Throwable t) {
                lastError = t;
            }
            Thread.sleep(200);
        }
        if (lastError != null) {
            throw new AssertionError("Timed out waiting for condition", lastError);
        }
        throw new AssertionError("Timed out waiting for condition");
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable != null) {
            try {
                closeable.close();
            } catch (Exception ignored) {
                // Ignore
            }
        }
    }

    private record RegisteredUser(UUID userId, String accessToken) {
    }

    @FunctionalInterface
    private interface ThrowingBooleanSupplier {
        boolean getAsBoolean() throws Exception;
    }
}
