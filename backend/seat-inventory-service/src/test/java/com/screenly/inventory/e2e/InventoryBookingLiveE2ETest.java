package com.screenly.inventory.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.PaymentSuccessEvent;
import com.screenly.inventory.entity.ReservationStatus;
import com.screenly.inventory.repository.SeatReservationRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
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
import java.sql.PreparedStatement;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Live multi-service integration test spanning Client -> ApiGateway -> UserService / EventCatalogService /
 * BookingService <-> SeatInventoryService over real HTTP, PostgreSQL 16, Redis 7, and Apache Kafka.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class InventoryBookingLiveE2ETest {

    private static final String JWT_SECRET =
            "screenly-inv-e2e-jwt-secret-key-minimum-64-characters-0123456789abcdef";
    private static final String INTERNAL_AUTH_SECRET =
            "screenly-inv-e2e-internal-auth-secret-minimum-32-chars!!";
    private static final String INTERNAL_SERVICE_SECRET =
            "screenly-inv-e2e-internal-service-secret-min-32-chars!!";
    private static final String ADMIN_EMAIL = "admin@screenly.dev";
    private static final String ADMIN_PASSWORD = "LiveAdminPassword!2026";

    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("screenly_inventory")
            .withUsername("screenly")
            .withPassword("screenly_live_e2e_pw");

    private static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    private static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"));

    private static final InventoryServiceProcessRunner USER_SERVICE;
    private static final InventoryServiceProcessRunner CATALOG_SERVICE;

    static {
        POSTGRES.start();
        REDIS.start();
        KAFKA.start();

        try (Connection conn = DriverManager.getConnection(
                POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE screenly_users");
            stmt.execute("CREATE DATABASE screenly_catalog");
            stmt.execute("CREATE DATABASE screenly_bookings");
        } catch (Exception ex) {
            throw new IllegalStateException("Failed initializing live E2E databases", ex);
        }

        String dbHost = POSTGRES.getHost();
        String dbPort = String.valueOf(POSTGRES.getMappedPort(5432));

        USER_SERVICE = InventoryServiceProcessRunner.start(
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

        CATALOG_SERVICE = InventoryServiceProcessRunner.start(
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
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> String.valueOf(REDIS.getMappedPort(6379)));
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.listener.auto-startup", () -> "true");
        registry.add("screenly.scheduling.enabled", () -> "true");
        registry.add("screenly.catalog.base-url", CATALOG_SERVICE::getBaseUrl);
        registry.add("screenly.internal-auth.secret", () -> INTERNAL_AUTH_SECRET);
        registry.add("screenly.internal-service-auth.secret", () -> INTERNAL_SERVICE_SECRET);
    }

    @LocalServerPort
    private int inventoryPort;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private SeatReservationRepository seatReservationRepository;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    private final HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private InventoryServiceProcessRunner bookingService;
    private InventoryServiceProcessRunner apiGateway;
    private String gatewayBaseUrl;
    private String adminToken;

    @BeforeAll
    void startBookingAndGateway() throws Exception {
        for (MessageListenerContainer container : kafkaListenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, 3);
        }

        bookingService = InventoryServiceProcessRunner.start(
                "booking-service",
                "com.screenly.booking.BookingServiceApplication",
                Map.ofEntries(
                        Map.entry("DB_HOST", POSTGRES.getHost()),
                        Map.entry("DB_PORT", String.valueOf(POSTGRES.getMappedPort(5432))),
                        Map.entry("DB_NAME", "screenly_bookings"),
                        Map.entry("DB_USER", POSTGRES.getUsername()),
                        Map.entry("DB_PASSWORD", POSTGRES.getPassword()),
                        Map.entry("KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers()),
                        Map.entry("SPRING_KAFKA_CONSUMER_GROUP_ID", "booking-live-e2e-" + UUID.randomUUID()),
                        Map.entry("CATALOG_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("CATALOG_SERVICE_PORT", String.valueOf(CATALOG_SERVICE.getPort())),
                        Map.entry("INVENTORY_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("INVENTORY_SERVICE_PORT", String.valueOf(inventoryPort)),
                        Map.entry("INVENTORY_RESERVATION_MODE", "SYNC_HTTP"),
                        Map.entry("SCREENLY_INTERNAL_AUTH_SECRET", INTERNAL_AUTH_SECRET),
                        Map.entry("SCREENLY_INTERNAL_SERVICE_SECRET", INTERNAL_SERVICE_SECRET),
                        Map.entry("SCREENLY_SCHEDULING_ENABLED", "true"),
                        Map.entry("SCREENLY_BOOKING_EXPIRY_POLL_INTERVAL_MS", "500"),
                        Map.entry("SCREENLY_BOOKING_RECOVERY_POLL_INTERVAL_MS", "500"),
                        Map.entry("SCREENLY_OUTBOX_POLL_INTERVAL_MS", "500")
                )
        );

        apiGateway = InventoryServiceProcessRunner.start(
                "api-gateway",
                "com.screenly.gateway.ApiGatewayApplication",
                Map.ofEntries(
                        Map.entry("USER_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("USER_SERVICE_PORT", String.valueOf(USER_SERVICE.getPort())),
                        Map.entry("CATALOG_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("CATALOG_SERVICE_PORT", String.valueOf(CATALOG_SERVICE.getPort())),
                        Map.entry("BOOKING_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("BOOKING_SERVICE_PORT", String.valueOf(bookingService.getPort())),
                        Map.entry("INVENTORY_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("INVENTORY_SERVICE_PORT", String.valueOf(inventoryPort)),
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
        closeQuietly(bookingService);
        closeQuietly(CATALOG_SERVICE);
        closeQuietly(USER_SERVICE);
        KAFKA.stop();
        REDIS.stop();
        POSTGRES.stop();
    }

    @Test
    void liveMultiServiceBookingInventoryGatewaySecurityConfirmAndSchedulerReleaseFlow() throws Exception {
        UUID showId = createShowViaGateway();

        // 1. Public Gateway GET /api/inventory/shows/{showId}/seats waits for Kafka materialization and returns 200
        awaitCondition(Duration.ofSeconds(20), () -> {
            try {
                return sendHttp("GET", gatewayBaseUrl + "/api/inventory/shows/" + showId + "/seats",
                        null, Map.of()).statusCode() == 200;
            } catch (Exception ex) {
                return false;
            }
        });

        HttpResponse<String> initialMap = sendHttp(
                "GET", gatewayBaseUrl + "/api/inventory/shows/" + showId + "/seats", null, Map.of());
        assertThat(initialMap.statusCode()).isEqualTo(200);
        assertThat(objectMapper.readTree(initialMap.body()).path("data").path("availableSeats").asLong()).isEqualTo(20L);

        // 2. External reservation calls through Gateway are blocked (403) even with valid ADMIN JWT
        HttpResponse<String> blockedExternal = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/inventory/reservations",
                objectMapper.writeValueAsString(Map.of(
                        "bookingId", UUID.randomUUID(),
                        "showId", showId,
                        "seatNumbers", List.of("A1"),
                        "ttlSeconds", 300
                )),
                Map.of("Authorization", "Bearer " + adminToken)
        );
        assertThat(blockedExternal.statusCode()).isEqualTo(403);

        // 3. Authenticated user reserves A1, A2 via Gateway -> Booking -> authenticated Inventory call
        RegisteredUser user1 = registerUser("Live User One", "live1-" + UUID.randomUUID() + "@screenly.dev");
        RegisteredUser user2 = registerUser("Live User Two", "live2-" + UUID.randomUUID() + "@screenly.dev");

        HttpResponse<String> booking1Resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", showId, "seatNumbers", List.of("A1", "A2"))),
                Map.of("Authorization", "Bearer " + user1.accessToken(), "Idempotency-Key", "k1-" + UUID.randomUUID())
        );
        assertThat(booking1Resp.statusCode()).isEqualTo(201);
        JsonNode booking1Data = objectMapper.readTree(booking1Resp.body()).path("data");
        UUID booking1Id = UUID.fromString(booking1Data.path("id").asText());
        String booking1Ref = booking1Data.path("bookingReference").asText();
        assertThat(booking1Data.path("status").asText()).isEqualTo("AWAITING_PAYMENT");

        HttpResponse<String> lockedMap = sendHttp(
                "GET", gatewayBaseUrl + "/api/inventory/shows/" + showId + "/seats", null, Map.of());
        JsonNode lockedData = objectMapper.readTree(lockedMap.body()).path("data");
        assertThat(lockedData.path("availableSeats").asLong()).isEqualTo(18L);
        assertThat(lockedData.path("lockedSeats").asLong()).isEqualTo(2L);

        // 4. Concurrent conflicting booking [A2, A3] gets 409; A3 remains available
        HttpResponse<String> conflictResp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", showId, "seatNumbers", List.of("A2", "A3"))),
                Map.of("Authorization", "Bearer " + user2.accessToken(), "Idempotency-Key", "k2-" + UUID.randomUUID())
        );
        assertThat(conflictResp.statusCode()).isEqualTo(409);

        // 5. PaymentSuccessEvent -> Booking confirms Inventory (/confirm with X-Internal-Service-Auth) & emits BookingConfirmedEvent
        EventEnvelope<PaymentSuccessEvent> payEvent = EventEnvelope.create(
                "PaymentSuccessEvent",
                "corr-live-pay",
                "payment-service",
                new PaymentSuccessEvent(
                        UUID.randomUUID(), booking1Id, booking1Ref, user1.userId(), user1.email(),
                        new BigDecimal("600.00"), "INR", "TXN-LIVE-999", Instant.now()
                )
        );
        kafkaTemplate.send(KafkaTopics.PAYMENT_SUCCESS, booking1Id.toString(),
                objectMapper.writeValueAsString(payEvent)).get();

        awaitCondition(Duration.ofSeconds(15), () -> seatReservationRepository.findByBookingId(booking1Id)
                .map(r -> r.getStatus() == ReservationStatus.CONFIRMED)
                .orElse(false));

        String confirmedEventMsg = awaitKafkaMessage(KafkaTopics.BOOKING_CONFIRMED, booking1Id.toString(), Duration.ofSeconds(15));
        assertThat(confirmedEventMsg).contains("TXN-LIVE-999");

        HttpResponse<String> confirmedMap = sendHttp(
                "GET", gatewayBaseUrl + "/api/inventory/shows/" + showId + "/seats", null, Map.of());
        JsonNode confirmedData = objectMapper.readTree(confirmedMap.body()).path("data");
        assertThat(confirmedData.path("bookedSeats").asLong()).isEqualTo(2L);
        assertThat(confirmedData.path("lockedSeats").asLong()).isEqualTo(0L);
        assertThat(confirmedData.path("availableSeats").asLong()).isEqualTo(18L);

        // 6. User2 books B1, Booking expires it autonomously in background scheduler (no user HTTP context) and releases Inventory
        HttpResponse<String> booking3Resp = sendHttp(
                "POST",
                gatewayBaseUrl + "/api/bookings",
                objectMapper.writeValueAsString(Map.of("showId", showId, "seatNumbers", List.of("B1"))),
                Map.of("Authorization", "Bearer " + user2.accessToken(), "Idempotency-Key", "k3-" + UUID.randomUUID())
        );
        assertThat(booking3Resp.statusCode()).isEqualTo(201);
        UUID booking3Id = UUID.fromString(objectMapper.readTree(booking3Resp.body()).path("data").path("id").asText());

        String bookingJdbcUrl = "jdbc:postgresql://" + POSTGRES.getHost() + ":" + POSTGRES.getMappedPort(5432) + "/screenly_bookings";
        try (Connection conn = DriverManager.getConnection(bookingJdbcUrl, POSTGRES.getUsername(), POSTGRES.getPassword());
             PreparedStatement ps = conn.prepareStatement("UPDATE bookings SET expires_at = ? WHERE id = ?")) {
            ps.setTimestamp(1, Timestamp.from(Instant.now().minusSeconds(60)));
            ps.setObject(2, booking3Id);
            ps.executeUpdate();
        }

        // Autonomous BookingExpirationScheduler + BookingRecoveryScheduler execute service-authenticated /release
        awaitCondition(Duration.ofSeconds(20), () -> seatReservationRepository.findByBookingId(booking3Id)
                .map(r -> r.getStatus() == ReservationStatus.RELEASED)
                .orElse(false));

        HttpResponse<String> releasedMap = sendHttp(
                "GET", gatewayBaseUrl + "/api/inventory/shows/" + showId + "/seats", null, Map.of());
        JsonNode releasedData = objectMapper.readTree(releasedMap.body()).path("data");
        assertThat(releasedData.path("availableSeats").asLong()).isEqualTo(18L);
        assertThat(releasedData.path("lockedSeats").asLong()).isEqualTo(0L);
        assertThat(releasedData.path("bookedSeats").asLong()).isEqualTo(2L);
    }

    private String loginAdmin() throws Exception {
        HttpResponse<String> resp = sendHttp("POST", gatewayBaseUrl + "/api/auth/login",
                objectMapper.writeValueAsString(Map.of("email", ADMIN_EMAIL, "password", ADMIN_PASSWORD)), Map.of());
        assertThat(resp.statusCode()).isEqualTo(200);
        return objectMapper.readTree(resp.body()).path("data").path("accessToken").asText();
    }

    private RegisteredUser registerUser(String name, String email) throws Exception {
        HttpResponse<String> resp = sendHttp("POST", gatewayBaseUrl + "/api/auth/register",
                objectMapper.writeValueAsString(Map.of(
                        "fullName", name,
                        "email", email,
                        "password", "Password!2026",
                        "phone", "+919876543210",
                        "preferredCity", "Bengaluru"
                )), Map.of());
        assertThat(resp.statusCode()).isEqualTo(201);
        JsonNode data = objectMapper.readTree(resp.body()).path("data");
        return new RegisteredUser(
                UUID.fromString(data.path("user").path("id").asText()),
                data.path("user").path("email").asText(),
                data.path("accessToken").asText()
        );
    }

    private UUID createShowViaGateway() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        Map<String, String> headers = Map.of("Authorization", "Bearer " + adminToken);

        UUID cityId = extractDataId(postJson(gatewayBaseUrl + "/api/admin/catalog/cities",
                Map.of("name", "Live City " + suffix, "state", "Karnataka"), headers));
        UUID venueId = extractDataId(postJson(gatewayBaseUrl + "/api/admin/catalog/venues",
                Map.of("cityId", cityId, "name", "Live Arena " + suffix, "address", "MG Road"), headers));
        UUID screenId = extractDataId(postJson(gatewayBaseUrl + "/api/admin/catalog/screens",
                Map.of("venueId", venueId, "name", "Screen " + suffix, "rows", 4, "seatsPerRow", 5,
                        "regularPrice", new BigDecimal("200.00"), "premiumPrice", new BigDecimal("350.00"),
                        "vipPrice", new BigDecimal("500.00")), headers));
        UUID eventId = extractDataId(postJson(gatewayBaseUrl + "/api/admin/catalog/events",
                Map.of("title", "Live Show " + suffix, "category", "CONCERT", "description", "Live test",
                        "language", "English", "durationMinutes", 120, "ageRating", "UA",
                        "basePrice", new BigDecimal("200.00")), headers));
        return extractDataId(postJson(gatewayBaseUrl + "/api/admin/catalog/shows",
                Map.of("eventId", eventId, "screenId", screenId,
                        "startTime", Instant.now().plus(2, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS),
                        "priceMultiplier", new BigDecimal("1.50")), headers));
    }

    private String postJson(String url, Map<String, Object> body, Map<String, String> headers) throws Exception {
        HttpResponse<String> resp = sendHttp("POST", url, objectMapper.writeValueAsString(body), headers);
        assertThat(resp.statusCode()).isEqualTo(201);
        return resp.body();
    }

    private UUID extractDataId(String json) throws Exception {
        return UUID.fromString(objectMapper.readTree(json).path("data").path("id").asText());
    }

    private HttpResponse<String> sendHttp(String method, String url, String body, Map<String, String> headers) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder().uri(URI.create(url)).timeout(Duration.ofSeconds(10));
        headers.forEach(builder::header);
        if (body != null) {
            builder.header("Content-Type", "application/json");
            builder.method(method, HttpRequest.BodyPublishers.ofString(body));
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private String awaitKafkaMessage(String topic, String requiredSubstring, Duration timeout) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "live-e2e-verify-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                for (ConsumerRecord<String, String> rec : records) {
                    if (rec.value().contains(requiredSubstring)) {
                        return rec.value();
                    }
                }
            }
        }
        throw new AssertionError("Did not observe Kafka message on " + topic + " containing " + requiredSubstring);
    }

    private void awaitCondition(Duration timeout, java.util.function.BooleanSupplier condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.onSpinWait();
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    private static void closeQuietly(InventoryServiceProcessRunner runner) {
        if (runner != null) {
            try {
                runner.close();
            } catch (Exception ignored) {
                // Best effort shutdown
            }
        }
    }

    private record RegisteredUser(UUID userId, String email, String accessToken) {
    }
}
