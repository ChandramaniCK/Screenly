package com.screenly.booking.e2e;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

/**
 * Shared Testcontainers and real sibling microservice runtime for Phase 3.6 E2E tests.
 * Manages PostgreSQL (separate service databases), Redis, Kafka, real user-service,
 * real event-catalog-service, and a controlled Phase 4 Inventory HTTP test double.
 */
public final class E2ETestEnvironment {

    public static final String TEST_JWT_SECRET =
            "screenly-e2e-test-jwt-secret-key-minimum-64-characters-long-0123456789";
    public static final String TEST_INTERNAL_AUTH_SECRET =
            "screenly-e2e-internal-auth-secret-minimum-32-chars-0123456789";
    public static final String TEST_INTERNAL_SERVICE_SECRET =
            "screenly-e2e-internal-service-secret-min-32-chars-0123456789";
    public static final String TEST_ADMIN_EMAIL = "admin@screenly.dev";
    public static final String TEST_ADMIN_PASSWORD = "E2eAdminPassword!2026";

    private static final Object LOCK = new Object();
    private static volatile E2ETestEnvironment instance;

    private final PostgreSQLContainer<?> postgres;
    private final KafkaContainer kafka;
    private final GenericContainer<?> redis;
    private final ControlledInventoryTestDouble inventoryDouble;
    private final ServiceProcessRunner userService;
    private final ServiceProcessRunner eventCatalogService;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;

    private E2ETestEnvironment() {
        this.objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();

        this.postgres = new PostgreSQLContainer<>("postgres:16-alpine")
                .withDatabaseName("screenly_bookings")
                .withUsername("screenly")
                .withPassword("screenly_e2e_db_pass");
        this.kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"));
        this.redis = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
                .withExposedPorts(6379);

        this.postgres.start();
        this.kafka.start();
        this.redis.start();

        preCreateInventoryTopics();
        createServiceDatabases();
        this.inventoryDouble = new ControlledInventoryTestDouble();

        String dbHost = postgres.getHost();
        String dbPort = String.valueOf(postgres.getMappedPort(5432));

        this.userService = ServiceProcessRunner.start(
                "user-service",
                "com.screenly.user.UserServiceApplication",
                Map.ofEntries(
                        Map.entry("DB_HOST", dbHost),
                        Map.entry("DB_PORT", dbPort),
                        Map.entry("DB_NAME", "screenly_users"),
                        Map.entry("DB_USER", postgres.getUsername()),
                        Map.entry("DB_PASSWORD", postgres.getPassword()),
                        Map.entry("SCREENLY_JWT_SECRET", TEST_JWT_SECRET),
                        Map.entry("SCREENLY_JWT_EXPIRATION_MS", "86400000"),
                        Map.entry("SCREENLY_ADMIN_SEED_ENABLED", "true"),
                        Map.entry("SCREENLY_ADMIN_EMAIL", TEST_ADMIN_EMAIL),
                        Map.entry("SCREENLY_ADMIN_PASSWORD", TEST_ADMIN_PASSWORD)
                ),
                List.of()
        );

        this.eventCatalogService = ServiceProcessRunner.start(
                "event-catalog-service",
                "com.screenly.catalog.EventCatalogServiceApplication",
                Map.ofEntries(
                        Map.entry("DB_HOST", dbHost),
                        Map.entry("DB_PORT", dbPort),
                        Map.entry("DB_NAME", "screenly_catalog"),
                        Map.entry("DB_USER", postgres.getUsername()),
                        Map.entry("DB_PASSWORD", postgres.getPassword()),
                        Map.entry("REDIS_HOST", redis.getHost()),
                        Map.entry("REDIS_PORT", String.valueOf(redis.getMappedPort(6379))),
                        Map.entry("KAFKA_BOOTSTRAP_SERVERS", kafka.getBootstrapServers()),
                        Map.entry("SCREENLY_CATALOG_SEED_ENABLED", "false")
                ),
                List.of()
        );

        Runtime.getRuntime().addShutdownHook(new Thread(this::shutdownAll, "e2e-env-shutdown"));
    }

    public static E2ETestEnvironment getOrStart() {
        E2ETestEnvironment current = instance;
        if (current != null) {
            return current;
        }
        synchronized (LOCK) {
            if (instance == null) {
                instance = new E2ETestEnvironment();
            }
            return instance;
        }
    }

    public ServiceProcessRunner startGatewayForBookingPort(int bookingPort) {
        return ServiceProcessRunner.start(
                "api-gateway",
                "com.screenly.gateway.ApiGatewayApplication",
                Map.ofEntries(
                        Map.entry("USER_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("USER_SERVICE_PORT", String.valueOf(userService.getPort())),
                        Map.entry("CATALOG_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("CATALOG_SERVICE_PORT", String.valueOf(eventCatalogService.getPort())),
                        Map.entry("BOOKING_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("BOOKING_SERVICE_PORT", String.valueOf(bookingPort)),
                        Map.entry("INVENTORY_SERVICE_HOST", "127.0.0.1"),
                        Map.entry("INVENTORY_SERVICE_PORT", String.valueOf(inventoryDouble.getPort())),
                        Map.entry("SCREENLY_JWT_SECRET", TEST_JWT_SECRET),
                        Map.entry("SCREENLY_INTERNAL_AUTH_SECRET", TEST_INTERNAL_AUTH_SECRET),
                        Map.entry("SCREENLY_INTERNAL_AUTH_MAX_AGE_SECONDS", "60")
                ),
                List.of()
        );
    }

    public String getBookingJdbcUrl() {
        return postgres.getJdbcUrl();
    }

    public String getDbUsername() {
        return postgres.getUsername();
    }

    public String getDbPassword() {
        return postgres.getPassword();
    }

    public String getKafkaBootstrapServers() {
        return kafka.getBootstrapServers();
    }

    public String getEventCatalogBaseUrl() {
        return eventCatalogService.getBaseUrl();
    }

    public String getInventoryBaseUrl() {
        return inventoryDouble.getBaseUrl();
    }

    public ControlledInventoryTestDouble getInventoryDouble() {
        return inventoryDouble;
    }

    public ObjectMapper getObjectMapper() {
        return objectMapper;
    }

    public HttpResponse<String> sendHttp(
            String method,
            String url,
            String jsonBody,
            Map<String, String> headers
    ) throws Exception {
        HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create(url))
                .timeout(Duration.ofSeconds(10));
        if (headers != null) {
            headers.forEach(builder::header);
        }
        if (jsonBody != null) {
            builder.header("Content-Type", "application/json");
            builder.method(method, HttpRequest.BodyPublishers.ofString(jsonBody));
        } else if ("POST".equalsIgnoreCase(method) || "PUT".equalsIgnoreCase(method)) {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        } else {
            builder.method(method, HttpRequest.BodyPublishers.noBody());
        }
        return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    public record RegisteredUser(UUID userId, String email, String accessToken) {
    }

    public RegisteredUser registerUserViaGateway(String gatewayBaseUrl, String fullName, String email, String password)
            throws Exception {
        String body = objectMapper.writeValueAsString(Map.of(
                "fullName", fullName,
                "email", email,
                "password", password,
                "phone", "+919876543210",
                "preferredCity", "Bengaluru"
        ));
        HttpResponse<String> response = sendHttp("POST", gatewayBaseUrl + "/api/auth/register", body, Map.of());
        if (response.statusCode() != 201) {
            throw new IllegalStateException("Expected 201 registering user via Gateway, got "
                    + response.statusCode() + ": " + response.body());
        }
        JsonNode root = objectMapper.readTree(response.body());
        JsonNode data = root.path("data");
        return new RegisteredUser(
                UUID.fromString(data.path("user").path("id").asText()),
                data.path("user").path("email").asText(),
                data.path("accessToken").asText()
        );
    }

    public String loginViaGateway(String gatewayBaseUrl, String email, String password) throws Exception {
        String body = objectMapper.writeValueAsString(Map.of(
                "email", email,
                "password", password
        ));
        HttpResponse<String> response = sendHttp("POST", gatewayBaseUrl + "/api/auth/login", body, Map.of());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("Expected 200 logging in via Gateway, got "
                    + response.statusCode() + ": " + response.body());
        }
        return objectMapper.readTree(response.body()).path("data").path("accessToken").asText();
    }

    public record CatalogShowFixture(UUID cityId, UUID venueId, UUID screenId, UUID eventId, UUID showId) {
    }

    public CatalogShowFixture createCatalogFixtureViaGateway(String gatewayBaseUrl, String adminToken) throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        Map<String, String> adminHeaders = Map.of(
                "Authorization", "Bearer " + adminToken,
                "X-Correlation-Id", "e2e-catalog-setup-" + suffix
        );

        UUID cityId = extractDataId(postAdminJson(gatewayBaseUrl + "/api/admin/catalog/cities",
                Map.of("name", "E2E City " + suffix, "state", "Karnataka"), adminHeaders));
        UUID venueId = extractDataId(postAdminJson(gatewayBaseUrl + "/api/admin/catalog/venues",
                Map.of("cityId", cityId, "name", "E2E Grand Arena " + suffix, "address", "100 E2E Blvd"), adminHeaders));
        UUID screenId = extractDataId(postAdminJson(gatewayBaseUrl + "/api/admin/catalog/screens",
                Map.of(
                        "venueId", venueId,
                        "name", "Screen " + suffix,
                        "rows", 4,
                        "seatsPerRow", 5,
                        "regularPrice", new BigDecimal("200.00"),
                        "premiumPrice", new BigDecimal("350.00"),
                        "vipPrice", new BigDecimal("500.00")
                ), adminHeaders));
        UUID eventId = extractDataId(postAdminJson(gatewayBaseUrl + "/api/admin/catalog/events",
                Map.of(
                        "title", "E2E Live Symphony " + suffix,
                        "category", "CONCERT",
                        "description", "End-to-end verification event",
                        "language", "English",
                        "durationMinutes", 120,
                        "ageRating", "UA",
                        "basePrice", new BigDecimal("200.00")
                ), adminHeaders));
        UUID showId = extractDataId(postAdminJson(gatewayBaseUrl + "/api/admin/catalog/shows",
                Map.of(
                        "eventId", eventId,
                        "screenId", screenId,
                        "startTime", Instant.now().plus(2, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS),
                        "priceMultiplier", new BigDecimal("1.50")
                ), adminHeaders));

        return new CatalogShowFixture(cityId, venueId, screenId, eventId, showId);
    }

    public List<String> pollTopicMessages(String topic, Duration timeout) {
        return awaitTopicMessagesContaining(topic, null, timeout);
    }

    public List<String> awaitTopicMessagesContaining(String topic, String requiredSubstring, Duration timeout) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "e2e-verifier-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());

        List<String> messages = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            Instant deadline = Instant.now().plus(timeout);
            while (Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> rec : records) {
                    messages.add(rec.value());
                }
                if (requiredSubstring == null && !messages.isEmpty()) {
                    break;
                }
                if (requiredSubstring != null && messages.stream().anyMatch(m -> m.contains(requiredSubstring))) {
                    break;
                }
            }
        }
        return messages;
    }

    public void publishKafkaMessage(String topic, String key, String payload) throws Exception {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            producer.send(new ProducerRecord<>(topic, key, payload)).get();
        }
    }

    private String postAdminJson(String url, Map<String, Object> payload, Map<String, String> headers) throws Exception {
        String body = objectMapper.writeValueAsString(payload);
        HttpResponse<String> response = sendHttp("POST", url, body, headers);
        if (response.statusCode() != 201) {
            throw new IllegalStateException("Expected 201 from " + url + ", got "
                    + response.statusCode() + ": " + response.body());
        }
        return response.body();
    }

    private UUID extractDataId(String json) throws Exception {
        return UUID.fromString(objectMapper.readTree(json).path("data").path("id").asText());
    }

    private void preCreateInventoryTopics() {
        try (org.apache.kafka.clients.admin.AdminClient admin = org.apache.kafka.clients.admin.AdminClient.create(
                Map.of(org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                    new org.apache.kafka.clients.admin.NewTopic(com.screenly.common.event.KafkaTopics.SEATS_RESERVED, 3, (short) 1),
                    new org.apache.kafka.clients.admin.NewTopic(com.screenly.common.event.KafkaTopics.SEATS_RESERVATION_FAILED, 3, (short) 1),
                    new org.apache.kafka.clients.admin.NewTopic(com.screenly.common.event.KafkaTopics.SEATS_EXPIRED, 3, (short) 1)
            )).all().get(30, java.util.concurrent.TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed pre-creating E2E inventory Kafka topics", ex);
        }
    }

    private void createServiceDatabases() {
        try (Connection conn = DriverManager.getConnection(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
             Statement stmt = conn.createStatement()) {
            stmt.execute("CREATE DATABASE screenly_users");
            stmt.execute("CREATE DATABASE screenly_catalog");
        } catch (Exception ex) {
            throw new IllegalStateException("Failed creating service databases in PostgreSQL container", ex);
        }
    }

    private void shutdownAll() {
        try {
            eventCatalogService.close();
        } catch (Exception ignored) {
        }
        try {
            userService.close();
        } catch (Exception ignored) {
        }
        try {
            inventoryDouble.close();
        } catch (Exception ignored) {
        }
        try {
            redis.stop();
        } catch (Exception ignored) {
        }
        try {
            kafka.stop();
        } catch (Exception ignored) {
        }
        try {
            postgres.stop();
        } catch (Exception ignored) {
        }
    }
}
