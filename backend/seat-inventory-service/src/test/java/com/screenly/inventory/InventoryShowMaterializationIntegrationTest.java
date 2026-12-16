package com.screenly.inventory;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.ShowCreatedEvent;
import com.screenly.inventory.entity.ProcessedEvent;
import com.screenly.inventory.entity.SeatStatus;
import com.screenly.inventory.entity.ShowInventory;
import com.screenly.inventory.entity.ShowInventoryStatus;
import com.screenly.inventory.entity.ShowSeat;
import com.screenly.inventory.exception.InvalidCatalogDataException;
import com.screenly.inventory.repository.ProcessedEventRepository;
import com.screenly.inventory.repository.ShowInventoryRepository;
import com.screenly.inventory.repository.ShowSeatRepository;
import com.screenly.inventory.service.ShowMaterializationService;
import com.sun.net.httpserver.HttpServer;
import jakarta.persistence.EntityManagerFactory;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.hibernate.SessionFactory;
import org.hibernate.stat.Statistics;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class InventoryShowMaterializationIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("screenly_inventory")
            .withUsername("screenly")
            .withPassword("test_pg_pass");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"));

    private static HttpServer catalogStubServer;
    private static ExecutorService catalogStubExecutor;
    private static final Map<UUID, StubResponse> showResponses = new ConcurrentHashMap<>();
    private static final Map<UUID, StubResponse> screenSeatResponses = new ConcurrentHashMap<>();
    private static final AtomicInteger showLookupCount = new AtomicInteger();
    private static final AtomicInteger screenSeatsLookupCount = new AtomicInteger();

    @BeforeAll
    static void startCatalogStubServer() throws IOException {
        catalogStubServer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        catalogStubExecutor = Executors.newCachedThreadPool();
        catalogStubServer.setExecutor(catalogStubExecutor);
        catalogStubServer.createContext("/api/catalog/shows/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            String rawId = path.substring("/api/catalog/shows/".length());
            showLookupCount.incrementAndGet();
            try {
                UUID showId = UUID.fromString(rawId);
                StubResponse stub = showResponses.get(showId);
                if (stub == null) {
                    writeJson(exchange, 404, "{\"success\":false,\"errorCode\":\"RESOURCE_NOT_FOUND\"}");
                } else {
                    writeJson(exchange, stub.statusCode(), stub.bodySupplier().get());
                }
            } catch (IllegalArgumentException ex) {
                writeJson(exchange, 400, "{\"success\":false,\"errorCode\":\"BAD_REQUEST\"}");
            }
        });

        catalogStubServer.createContext("/api/catalog/screens/", exchange -> {
            String path = exchange.getRequestURI().getPath();
            if (!path.endsWith("/seats")) {
                writeJson(exchange, 404, "{\"success\":false}");
                return;
            }
            String rawId = path.substring("/api/catalog/screens/".length(), path.length() - "/seats".length());
            screenSeatsLookupCount.incrementAndGet();
            try {
                UUID screenId = UUID.fromString(rawId);
                StubResponse stub = screenSeatResponses.get(screenId);
                if (stub == null) {
                    writeJson(exchange, 404, "{\"success\":false,\"errorCode\":\"RESOURCE_NOT_FOUND\"}");
                } else {
                    writeJson(exchange, stub.statusCode(), stub.bodySupplier().get());
                }
            } catch (IllegalArgumentException ex) {
                writeJson(exchange, 400, "{\"success\":false,\"errorCode\":\"BAD_REQUEST\"}");
            }
        });
        catalogStubServer.start();
    }

    @AfterAll
    static void stopCatalogStubServer() {
        if (catalogStubServer != null) {
            catalogStubServer.stop(0);
        }
        if (catalogStubExecutor != null) {
            catalogStubExecutor.shutdownNow();
        }
    }

    private static void writeJson(com.sun.net.httpserver.HttpExchange exchange, int status, String body) throws IOException {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.listener.auto-startup", () -> "true");
        registry.add("screenly.scheduling.enabled", () -> "false");
        registry.add("spring.jpa.properties.hibernate.generate_statistics", () -> "true");
        registry.add("screenly.catalog.base-url", () -> "http://localhost:" + catalogStubServer.getAddress().getPort());
        registry.add("screenly.internal-auth.secret", () -> "test-pg-internal-auth-secret-minimum-32-chars!!");
        registry.add("screenly.internal-service-auth.secret", () -> "test-pg-internal-service-secret-min-32-chars!!");
    }

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private ShowInventoryRepository showInventoryRepository;

    @Autowired
    private ShowSeatRepository showSeatRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private ShowMaterializationService showMaterializationService;

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    @Autowired
    private MockMvc mockMvc;

    @BeforeEach
    void resetState() {
        showResponses.clear();
        screenSeatResponses.clear();
        showLookupCount.set(0);
        screenSeatsLookupCount.set(0);
        jdbcTemplate.execute("""
                TRUNCATE TABLE seat_reservation_items, show_seats, seat_reservations,
                show_inventories, outbox_events, processed_events CASCADE
                """);
    }

    @Test
    void consumesShowCreatedEventMaterializesSeatsAndServesAvailabilityWithoutNPlusOne() throws Exception {
        UUID showId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID venueId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        Instant startTime = Instant.parse("2026-12-26T18:30:00Z");

        stubValidShow(showId, eventId, venueId, screenId, startTime, "1.50", "SCHEDULED");
        stubScreenSeats(screenId, List.of(
                new StubSeat("B1", "B", 1, "VIP", "400.00"),
                new StubSeat("A2", "A", 2, "REGULAR", "200.00"),
                new StubSeat("A1", "A", 1, "REGULAR", "200.00")
        ));

        UUID kafkaEventId = UUID.randomUUID();
        EventEnvelope<ShowCreatedEvent> envelope = envelope(
                kafkaEventId,
                "corr-mat-1",
                new ShowCreatedEvent(showId, eventId, "Concert", "CONCERT", venueId, "Arena", "Bengaluru",
                        screenId, "Main Hall", startTime, List.of())
        );

        kafkaTemplate.send(KafkaTopics.SHOW_CREATED, showId.toString(), objectMapper.writeValueAsString(envelope)).get(10, TimeUnit.SECONDS);

        awaitCondition(Duration.ofSeconds(15), () -> showInventoryRepository.existsById(showId)
                && showSeatRepository.countByShowShowIdAndStatus(showId, SeatStatus.AVAILABLE) == 3);

        ShowInventory inventory = showInventoryRepository.findById(showId).orElseThrow();
        assertThat(inventory.getEventId()).isEqualTo(eventId);
        assertThat(inventory.getScreenId()).isEqualTo(screenId);
        assertThat(inventory.getTotalSeats()).isEqualTo(3);
        assertThat(inventory.getStatus()).isEqualTo(ShowInventoryStatus.ACTIVE);

        List<ShowSeat> seats = showSeatRepository.findAllByShowShowIdOrderByRowLabelAscColumnNumberAscSeatNumberAsc(showId);
        assertThat(seats).extracting(ShowSeat::getSeatNumber).containsExactly("A1", "A2", "B1");
        assertThat(seats.get(0).getPrice()).isEqualByComparingTo(new BigDecimal("300.00"));
        assertThat(seats.get(2).getPrice()).isEqualByComparingTo(new BigDecimal("600.00"));
        assertThat(processedEventRepository.existsById(kafkaEventId)).isTrue();

        // Duplicate delivery of the exact same eventId should be consumed and ignored without calling Catalog again
        int lookupsBeforeDuplicate = showLookupCount.get();
        long offsetBeforeDuplicate = readCommittedOffsetSum(KafkaTopics.SHOW_CREATED, "inventory-group");
        kafkaTemplate.send(KafkaTopics.SHOW_CREATED, showId.toString(), objectMapper.writeValueAsString(envelope)).get(10, TimeUnit.SECONDS);
        awaitCondition(Duration.ofSeconds(15), () -> readCommittedOffsetSum(KafkaTopics.SHOW_CREATED, "inventory-group")
                >= offsetBeforeDuplicate + 1);
        assertThat(showSeatRepository.count()).isEqualTo(3);
        assertThat(processedEventRepository.count()).isEqualTo(1);
        assertThat(showLookupCount.get()).isEqualTo(lookupsBeforeDuplicate);

        // Verify public GET availability API and bounded SQL query count (no N+1)
        Statistics stats = entityManagerFactory.unwrap(SessionFactory.class).getStatistics();
        stats.setStatisticsEnabled(true);
        stats.clear();

        mockMvc.perform(get("/api/inventory/shows/{showId}/seats", showId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.data.showId").value(showId.toString()))
                .andExpect(jsonPath("$.data.status").value("ACTIVE"))
                .andExpect(jsonPath("$.data.totalSeats").value(3))
                .andExpect(jsonPath("$.data.availableSeats").value(3))
                .andExpect(jsonPath("$.data.lockedSeats").value(0))
                .andExpect(jsonPath("$.data.bookedSeats").value(0))
                .andExpect(jsonPath("$.data.seats[0].seatNumber").value("A1"))
                .andExpect(jsonPath("$.data.seats[0].price").value(300.00))
                .andExpect(jsonPath("$.data.seats[2].seatNumber").value("B1"))
                .andExpect(jsonPath("$.data.seats[2].price").value(600.00))
                .andExpect(content().string(not(containsString("lockedByBookingId"))))
                .andExpect(content().string(not(containsString("activeReservation"))));

        long statementCount = stats.getPrepareStatementCount();
        assertThat(statementCount).isBetween(2L, 3L);
    }

    @Test
    void handlesConcurrentDuplicateAndDistinctEventsSafelyWithoutDuplicates() throws Exception {
        UUID showId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID venueId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        Instant startTime = Instant.parse("2026-12-27T15:00:00Z");

        stubValidShow(showId, eventId, venueId, screenId, startTime, "1.00", "SCHEDULED");
        stubScreenSeats(screenId, List.of(
                new StubSeat("A1", "A", 1, "REGULAR", "150.00"),
                new StubSeat("A2", "A", 2, "REGULAR", "150.00")
        ));

        UUID sharedKafkaEventId = UUID.randomUUID();
        UUID distinctKafkaEventId = UUID.randomUUID();
        ShowCreatedEvent payload = new ShowCreatedEvent(showId, eventId, "Comedy", "COMEDY",
                venueId, "Club", "Mumbai", screenId, "Room 1", startTime, List.of());

        List<EventEnvelope<ShowCreatedEvent>> envelopes = List.of(
                envelope(sharedKafkaEventId, "corr-1", payload),
                envelope(sharedKafkaEventId, "corr-1", payload),
                envelope(distinctKafkaEventId, "corr-2", payload),
                envelope(distinctKafkaEventId, "corr-2", payload)
        );

        ExecutorService pool = Executors.newFixedThreadPool(4);
        CountDownLatch startGate = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (EventEnvelope<ShowCreatedEvent> env : envelopes) {
                futures.add(pool.submit((Callable<Void>) () -> {
                    startGate.await(5, TimeUnit.SECONDS);
                    showMaterializationService.handleShowCreated(env);
                    return null;
                }));
            }
            startGate.countDown();
            for (Future<?> future : futures) {
                future.get(15, TimeUnit.SECONDS);
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(showInventoryRepository.count()).isEqualTo(1);
        assertThat(showSeatRepository.countByShowShowIdAndStatus(showId, SeatStatus.AVAILABLE)).isEqualTo(2);
        assertThat(processedEventRepository.existsById(sharedKafkaEventId)).isTrue();
        assertThat(processedEventRepository.existsById(distinctKafkaEventId)).isTrue();
    }

    @Test
    void cancelledShowAvailabilityIsConsistentBeforeAfterAndUnderConcurrentRace() throws Exception {
        // 1. Pre-materialization cancellation: persisted CANCELLED inventory with zero available seats
        UUID preCancelledShowId = UUID.randomUUID();
        UUID eventId1 = UUID.randomUUID();
        UUID venueId = UUID.randomUUID();
        UUID screenId1 = UUID.randomUUID();
        Instant startTime1 = Instant.parse("2026-12-28T17:00:00Z");

        stubValidShow(preCancelledShowId, eventId1, venueId, screenId1, startTime1, "1.00", "CANCELLED");
        stubScreenSeats(screenId1, List.of(
                new StubSeat("A1", "A", 1, "REGULAR", "200.00"),
                new StubSeat("A2", "A", 2, "REGULAR", "200.00")
        ));

        UUID preCancelEventId = UUID.randomUUID();
        EventEnvelope<ShowCreatedEvent> preCancelEnvelope = envelope(
                preCancelEventId,
                "corr-cancel-pre",
                new ShowCreatedEvent(preCancelledShowId, eventId1, "Play", "THEATRE", venueId, "Stage", "Delhi",
                        screenId1, "Stage 1", startTime1, List.of())
        );
        kafkaTemplate.send(KafkaTopics.SHOW_CREATED, preCancelledShowId.toString(),
                objectMapper.writeValueAsString(preCancelEnvelope)).get(10, TimeUnit.SECONDS);

        awaitCondition(Duration.ofSeconds(15), () -> processedEventRepository.existsById(preCancelEventId));

        ShowInventory preCancelled = showInventoryRepository.findById(preCancelledShowId).orElseThrow();
        assertThat(preCancelled.getStatus()).isEqualTo(ShowInventoryStatus.CANCELLED);
        assertThat(preCancelled.getTotalSeats()).isEqualTo(2);

        mockMvc.perform(get("/api/inventory/shows/{showId}/seats", preCancelledShowId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("CANCELLED"))
                .andExpect(jsonPath("$.data.totalSeats").value(2))
                .andExpect(jsonPath("$.data.availableSeats").value(0))
                .andExpect(jsonPath("$.data.seats[0].status").value("UNAVAILABLE"))
                .andExpect(jsonPath("$.data.seats[1].status").value("UNAVAILABLE"));

        // 2. Post-materialization cancellation flips ACTIVE -> CANCELLED and zeros availableSeats consistently
        UUID postCancelledShowId = UUID.randomUUID();
        UUID eventId2 = UUID.randomUUID();
        UUID screenId2 = UUID.randomUUID();
        Instant startTime2 = Instant.parse("2026-12-28T20:00:00Z");

        stubValidShow(postCancelledShowId, eventId2, venueId, screenId2, startTime2, "1.00", "SCHEDULED");
        stubScreenSeats(screenId2, List.of(
                new StubSeat("B1", "B", 1, "REGULAR", "200.00")
        ));
        showMaterializationService.handleShowCreated(envelope(
                UUID.randomUUID(),
                "corr-mat-first",
                new ShowCreatedEvent(postCancelledShowId, eventId2, "Play", "THEATRE", venueId, "Stage", "Delhi",
                        screenId2, "Stage 2", startTime2, List.of())
        ));
        assertThat(showInventoryRepository.findById(postCancelledShowId).orElseThrow().getStatus())
                .isEqualTo(ShowInventoryStatus.ACTIVE);

        stubValidShow(postCancelledShowId, eventId2, venueId, screenId2, startTime2, "1.00", "CANCELLED");
        showMaterializationService.handleShowCreated(envelope(
                UUID.randomUUID(),
                "corr-cancel-post",
                new ShowCreatedEvent(postCancelledShowId, eventId2, "Play", "THEATRE", venueId, "Stage", "Delhi",
                        screenId2, "Stage 2", startTime2, List.of())
        ));

        assertThat(showInventoryRepository.findById(postCancelledShowId).orElseThrow().getStatus())
                .isEqualTo(ShowInventoryStatus.CANCELLED);
        mockMvc.perform(get("/api/inventory/shows/{showId}/seats", postCancelledShowId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("CANCELLED"))
                .andExpect(jsonPath("$.data.totalSeats").value(1))
                .andExpect(jsonPath("$.data.availableSeats").value(0))
                .andExpect(jsonPath("$.data.seats[0].status").value("UNAVAILABLE"));

        // 3. Concurrent SCHEDULED vs CANCELLED materialization race cannot overwrite CANCELLED back to ACTIVE
        UUID racedShowId = UUID.randomUUID();
        UUID racedEventId = UUID.randomUUID();
        UUID racedScreenId = UUID.randomUUID();
        Instant racedStart = Instant.parse("2026-12-28T22:00:00Z");
        stubScreenSeats(racedScreenId, List.of(new StubSeat("C1", "C", 1, "VIP", "300.00")));
        CountDownLatch bothFetchedShow = new CountDownLatch(2);
        AtomicInteger showCallSeq = new AtomicInteger();
        showResponses.put(racedShowId, new StubResponse(200, () -> "") {
            @Override
            public Supplier<String> bodySupplier() {
                int call = showCallSeq.incrementAndGet();
                String status = (call % 2 == 1) ? "SCHEDULED" : "CANCELLED";
                String json = buildShowJson(racedShowId, racedEventId, venueId, racedScreenId, racedStart, "1.00", status);
                return () -> {
                    bothFetchedShow.countDown();
                    try {
                        bothFetchedShow.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException ignored) {
                        Thread.currentThread().interrupt();
                    }
                    return json;
                };
            }
        });

        ShowCreatedEvent racedPayload = new ShowCreatedEvent(racedShowId, racedEventId, "Concert", "CONCERT",
                venueId, "Arena", "Delhi", racedScreenId, "Hall", racedStart, List.of());
        ExecutorService racePool = Executors.newFixedThreadPool(2);
        try {
            Future<?> f1 = racePool.submit(() -> showMaterializationService.handleShowCreated(
                    envelope(UUID.randomUUID(), "corr-race-1", racedPayload)));
            Future<?> f2 = racePool.submit(() -> showMaterializationService.handleShowCreated(
                    envelope(UUID.randomUUID(), "corr-race-2", racedPayload)));
            f1.get(15, TimeUnit.SECONDS);
            f2.get(15, TimeUnit.SECONDS);
        } finally {
            racePool.shutdownNow();
        }

        assertThat(showInventoryRepository.findById(racedShowId).orElseThrow().getStatus())
                .isEqualTo(ShowInventoryStatus.CANCELLED);
        assertThat(showSeatRepository.countByShowShowIdAndStatus(racedShowId, SeatStatus.AVAILABLE)).isEqualTo(1);
        mockMvc.perform(get("/api/inventory/shows/{showId}/seats", racedShowId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("CANCELLED"))
                .andExpect(jsonPath("$.data.availableSeats").value(0));
    }

    @Test
    void malformedJsonPermanentBadDataAndExhausted404RouteToDltWithPayloadAndHeadersWithoutMarkingProcessed() throws Exception {
        String dltTopic = KafkaTopics.SHOW_CREATED + KafkaTopics.DLT_SUFFIX;

        try (KafkaConsumer<String, String> dltConsumer = createDltConsumer(dltTopic)) {
            // 1. Malformed JSON payload -> immediate DLT with original payload & exception headers
            String badKey = UUID.randomUUID().toString();
            String badJson = "{not-valid-json";
            kafkaTemplate.send(KafkaTopics.SHOW_CREATED, badKey, badJson).get(10, TimeUnit.SECONDS);

            ConsumerRecord<String, String> malformedRecord = awaitDltRecord(dltConsumer, badKey, Duration.ofSeconds(15));
            assertThat(malformedRecord).isNotNull();
            assertThat(malformedRecord.value()).isEqualTo(badJson);
            assertDltExceptionHeadersPresent(malformedRecord, IllegalArgumentException.class);

            // 2. Permanent 400 Bad Request from Catalog -> immediate DLT without marking processed_events
            UUID invalidShowId = UUID.randomUUID();
            UUID invalidEventId = UUID.randomUUID();
            showResponses.put(invalidShowId, new StubResponse(400, () -> "{\"success\":false,\"errorCode\":\"BAD_REQUEST\"}"));
            String invalidShowPayload = objectMapper.writeValueAsString(envelope(
                    invalidEventId,
                    "corr-invalid-show",
                    new ShowCreatedEvent(invalidShowId, UUID.randomUUID(), "Bad", "MOVIE",
                            UUID.randomUUID(), "V", "City", UUID.randomUUID(), "S1",
                            Instant.parse("2026-12-29T17:00:00Z"), List.of())
            ));
            kafkaTemplate.send(KafkaTopics.SHOW_CREATED, invalidShowId.toString(), invalidShowPayload).get(10, TimeUnit.SECONDS);

            ConsumerRecord<String, String> invalidDlt = awaitDltRecord(
                    dltConsumer, invalidShowId.toString(), Duration.ofSeconds(15));
            assertThat(invalidDlt).isNotNull();
            assertThat(invalidDlt.value()).isEqualTo(invalidShowPayload);
            assertDltExceptionHeadersPresent(invalidDlt, InvalidCatalogDataException.class);
            assertThat(processedEventRepository.existsById(invalidEventId)).isFalse();

            // 3. Persistent Catalog 404 exhausts bounded retries -> DLT with original payload & headers, not marked processed
            UUID missingShowId = UUID.randomUUID();
            UUID missingEventId = UUID.randomUUID();
            AtomicInteger notFoundAttempts = new AtomicInteger();
            showResponses.put(missingShowId, new StubResponse(404, () -> "{\"success\":false,\"errorCode\":\"RESOURCE_NOT_FOUND\"}") {
                @Override
                int statusCode() {
                    notFoundAttempts.incrementAndGet();
                    return 404;
                }
            });
            String missingShowPayload = objectMapper.writeValueAsString(envelope(
                    missingEventId,
                    "corr-missing-show",
                    new ShowCreatedEvent(missingShowId, UUID.randomUUID(), "Missing", "MOVIE",
                            UUID.randomUUID(), "V", "City", UUID.randomUUID(), "S1",
                            Instant.parse("2026-12-29T18:00:00Z"), List.of())
            ));
            kafkaTemplate.send(KafkaTopics.SHOW_CREATED, missingShowId.toString(), missingShowPayload).get(10, TimeUnit.SECONDS);

            ConsumerRecord<String, String> missingShowDlt = awaitDltRecord(
                    dltConsumer, missingShowId.toString(), Duration.ofSeconds(25));
            assertThat(missingShowDlt).isNotNull();
            assertThat(missingShowDlt.value()).isEqualTo(missingShowPayload);
            assertDltExceptionHeadersPresent(missingShowDlt, null);
            assertThat(notFoundAttempts.get()).isGreaterThanOrEqualTo(2);
            assertThat(processedEventRepository.existsById(missingEventId)).isFalse();
            assertThat(showInventoryRepository.existsById(missingShowId)).isFalse();
            assertThat(showSeatRepository.count()).isZero();
        }
    }

    @Test
    void temporaryCatalog404RetriesWithoutMarkingProcessedAndSucceedsWhenVisible() throws Exception {
        UUID showId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID venueId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        Instant startTime = Instant.parse("2026-12-30T17:00:00Z");

        AtomicInteger attempts = new AtomicInteger(0);
        String validShowJson = buildShowJson(showId, eventId, venueId, screenId, startTime, "1.25", "SCHEDULED");
        showResponses.put(showId, new StubResponse(200, () -> validShowJson) {
            @Override
            int statusCode() {
                return attempts.incrementAndGet() == 1 ? 404 : 200;
            }
        });
        stubScreenSeats(screenId, List.of(new StubSeat("A1", "A", 1, "REGULAR", "200.00")));

        UUID kafkaEventId = UUID.randomUUID();
        EventEnvelope<ShowCreatedEvent> envelope = envelope(
                kafkaEventId,
                "corr-404-recover",
                new ShowCreatedEvent(showId, eventId, "Show", "MOVIE", venueId, "Venue", "City",
                        screenId, "Screen", startTime, List.of())
        );

        kafkaTemplate.send(KafkaTopics.SHOW_CREATED, showId.toString(), objectMapper.writeValueAsString(envelope)).get(10, TimeUnit.SECONDS);

        awaitCondition(Duration.ofSeconds(15), () -> showInventoryRepository.existsById(showId)
                && showSeatRepository.countByShowShowIdAndStatus(showId, SeatStatus.AVAILABLE) == 1);

        assertThat(attempts.get()).isGreaterThanOrEqualTo(2);
        assertThat(processedEventRepository.existsById(kafkaEventId)).isTrue();
    }

    @Test
    void transientCatalogFailureRetriesWithoutMarkingProcessedAndSucceedsWhenRecovered() throws Exception {
        UUID showId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID venueId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        Instant startTime = Instant.parse("2026-12-30T19:00:00Z");

        AtomicInteger attempts = new AtomicInteger(0);
        String validShowJson = buildShowJson(showId, eventId, venueId, screenId, startTime, "1.00", "SCHEDULED");
        showResponses.put(showId, new StubResponse(200, () -> validShowJson));
        screenSeatResponses.put(screenId, new StubResponse(200, () -> {
            throw new IllegalStateException("unreachable");
        }));

        // Override shows endpoint behavior to fail with 503 on first call, then return 200
        showResponses.put(showId, new StubResponse(200, () -> validShowJson) {
            @Override
            public int statusCode() {
                return attempts.incrementAndGet() == 1 ? 503 : 200;
            }
        });
        stubScreenSeats(screenId, List.of(new StubSeat("A1", "A", 1, "REGULAR", "250.00")));

        UUID kafkaEventId = UUID.randomUUID();
        EventEnvelope<ShowCreatedEvent> envelope = envelope(
                kafkaEventId,
                "corr-retry",
                new ShowCreatedEvent(showId, eventId, "Show", "MOVIE", venueId, "Venue", "City",
                        screenId, "Screen", startTime, List.of())
        );

        kafkaTemplate.send(KafkaTopics.SHOW_CREATED, showId.toString(), objectMapper.writeValueAsString(envelope)).get(10, TimeUnit.SECONDS);

        awaitCondition(Duration.ofSeconds(15), () -> showInventoryRepository.existsById(showId)
                && showSeatRepository.countByShowShowIdAndStatus(showId, SeatStatus.AVAILABLE) == 1);

        assertThat(attempts.get()).isGreaterThanOrEqualTo(2);
        assertThat(processedEventRepository.existsById(kafkaEventId)).isTrue();
    }

    @Test
    void invalidSeatTemplatePreventsPartialMaterializationAndAllowsCleanRetryOnceFixed() {
        UUID showId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID venueId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        Instant startTime = Instant.parse("2026-12-31T20:00:00Z");

        stubValidShow(showId, eventId, venueId, screenId, startTime, "1.00", "SCHEDULED");
        // Second seat duplicates first seatNumber -> invalid Catalog data
        stubScreenSeats(screenId, List.of(
                new StubSeat("A1", "A", 1, "REGULAR", "200.00"),
                new StubSeat("a1", "A", 2, "REGULAR", "200.00")
        ));

        UUID kafkaEventId = UUID.randomUUID();
        EventEnvelope<ShowCreatedEvent> envelope = envelope(
                kafkaEventId,
                "corr-invalid-seats",
                new ShowCreatedEvent(showId, eventId, "Movie", "MOVIE", venueId, "Cinema", "Pune",
                        screenId, "Audi 1", startTime, List.of())
        );

        assertThatThrownBy(() -> showMaterializationService.handleShowCreated(envelope))
                .isInstanceOf(InvalidCatalogDataException.class)
                .hasMessageContaining("Duplicate seatNumber");

        assertThat(processedEventRepository.existsById(kafkaEventId)).isFalse();
        assertThat(showInventoryRepository.existsById(showId)).isFalse();
        assertThat(showSeatRepository.count()).isZero();

        // Excessive priceMultiplier (> 10.00) is also rejected without persisting inventory or processed_events
        stubValidShow(showId, eventId, venueId, screenId, startTime, "10.01", "SCHEDULED");
        assertThatThrownBy(() -> showMaterializationService.handleShowCreated(envelope))
                .isInstanceOf(InvalidCatalogDataException.class)
                .hasMessageContaining("priceMultiplier");
        assertThat(processedEventRepository.existsById(kafkaEventId)).isFalse();

        // Fix Catalog data and verify retry succeeds cleanly
        stubValidShow(showId, eventId, venueId, screenId, startTime, "1.00", "SCHEDULED");
        stubScreenSeats(screenId, List.of(
                new StubSeat("A1", "A", 1, "REGULAR", "200.00"),
                new StubSeat("A2", "A", 2, "REGULAR", "200.00")
        ));
        showMaterializationService.handleShowCreated(envelope);

        assertThat(processedEventRepository.existsById(kafkaEventId)).isTrue();
        assertThat(showInventoryRepository.existsById(showId)).isTrue();
        assertThat(showSeatRepository.countByShowShowIdAndStatus(showId, SeatStatus.AVAILABLE)).isEqualTo(2);
    }

    @Test
    void midTransactionSeatInsertFailureRollsBackProcessedEventAndInventoryCleanly() {
        UUID showId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID venueId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        Instant startTime = Instant.parse("2026-12-31T22:00:00Z");

        stubValidShow(showId, eventId, venueId, screenId, startTime, "1.00", "SCHEDULED");
        stubScreenSeats(screenId, List.of(
                new StubSeat("A1", "A", 1, "REGULAR", "200.00"),
                new StubSeat("FAIL_SEAT", "A", 2, "REGULAR", "200.00")
        ));

        UUID kafkaEventId = UUID.randomUUID();
        EventEnvelope<ShowCreatedEvent> envelope = envelope(
                kafkaEventId,
                "corr-tx-rollback",
                new ShowCreatedEvent(showId, eventId, "Movie", "MOVIE", venueId, "Cinema", "Pune",
                        screenId, "Audi 1", startTime, List.of())
        );

        jdbcTemplate.execute("""
                CREATE OR REPLACE FUNCTION fail_on_sentinel_seat() RETURNS TRIGGER AS $$
                BEGIN
                    IF NEW.seat_number = 'FAIL_SEAT' THEN
                        RAISE EXCEPTION 'Simulated seat persistence failure';
                    END IF;
                    RETURN NEW;
                END;
                $$ LANGUAGE plpgsql
                """);
        jdbcTemplate.execute("""
                CREATE TRIGGER trg_fail_on_sentinel_seat
                BEFORE INSERT ON show_seats
                FOR EACH ROW EXECUTE FUNCTION fail_on_sentinel_seat()
                """);

        try {
            assertThatThrownBy(() -> showMaterializationService.handleShowCreated(envelope))
                    .isInstanceOf(RuntimeException.class);

            assertThat(processedEventRepository.existsById(kafkaEventId)).isFalse();
            assertThat(showInventoryRepository.existsById(showId)).isFalse();
            assertThat(showSeatRepository.count()).isZero();
        } finally {
            jdbcTemplate.execute("DROP TRIGGER IF EXISTS trg_fail_on_sentinel_seat ON show_seats");
            jdbcTemplate.execute("DROP FUNCTION IF EXISTS fail_on_sentinel_seat()");
        }

        // Replay after fixing database fault succeeds cleanly
        showMaterializationService.handleShowCreated(envelope);
        assertThat(processedEventRepository.existsById(kafkaEventId)).isTrue();
        assertThat(showInventoryRepository.existsById(showId)).isTrue();
        assertThat(showSeatRepository.countByShowShowIdAndStatus(showId, SeatStatus.AVAILABLE)).isEqualTo(2);
    }

    private EventEnvelope<ShowCreatedEvent> envelope(UUID eventId, String correlationId, ShowCreatedEvent payload) {
        return new EventEnvelope<>(
                eventId,
                "ShowCreatedEvent",
                correlationId,
                Instant.now(),
                "event-catalog-service",
                payload
        );
    }

    private void stubValidShow(
            UUID showId,
            UUID eventId,
            UUID venueId,
            UUID screenId,
            Instant startTime,
            String multiplier,
            String status
    ) {
        String json = buildShowJson(showId, eventId, venueId, screenId, startTime, multiplier, status);
        showResponses.put(showId, new StubResponse(200, () -> json));
    }

    private String buildShowJson(
            UUID showId,
            UUID eventId,
            UUID venueId,
            UUID screenId,
            Instant startTime,
            String multiplier,
            String status
    ) {
        return """
                {
                  "success": true,
                  "message": "Show retrieved",
                  "data": {
                    "id": "%s",
                    "eventId": "%s",
                    "eventTitle": "Sample Event",
                    "category": "MOVIE",
                    "venueId": "%s",
                    "venueName": "Sample Venue",
                    "venueAddress": "123 Street",
                    "city": "Bengaluru",
                    "screenId": "%s",
                    "screenName": "Screen 1",
                    "showDate": "2026-12-26",
                    "startTime": "%s",
                    "endTime": "%s",
                    "priceMultiplier": %s,
                    "basePrice": 200.00,
                    "status": "%s"
                  }
                }
                """.formatted(showId, eventId, venueId, screenId, startTime, startTime.plusSeconds(7200), multiplier, status);
    }

    private void stubScreenSeats(UUID screenId, List<StubSeat> seats) {
        StringBuilder items = new StringBuilder();
        for (int i = 0; i < seats.size(); i++) {
            StubSeat seat = seats.get(i);
            if (i > 0) {
                items.append(',');
            }
            items.append("""
                    {
                      "id": "%s",
                      "screenId": "%s",
                      "seatNumber": "%s",
                      "rowLabel": "%s",
                      "columnNumber": %d,
                      "seatTier": "%s",
                      "defaultPrice": %s
                    }
                    """.formatted(UUID.randomUUID(), screenId, seat.seatNumber(), seat.rowLabel(),
                    seat.columnNumber(), seat.seatTier(), seat.defaultPrice()));
        }
        String payload = "{\"success\":true,\"message\":\"Seats retrieved\",\"data\":[" + items + "]}";
        screenSeatResponses.put(screenId, new StubResponse(200, () -> payload));
    }

    private KafkaConsumer<String, String> createDltConsumer(String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "inventory-dlt-test-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic));
        return consumer;
    }

    private ConsumerRecord<String, String> awaitDltRecord(
            KafkaConsumer<String, String> consumer,
            String expectedKey,
            Duration timeout
    ) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : records) {
                if (expectedKey.equals(record.key())) {
                    return record;
                }
            }
        }
        return null;
    }

    private long readCommittedOffsetSum(String topic, String groupId) {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
            Map<TopicPartition, OffsetAndMetadata> offsets = admin.listConsumerGroupOffsets(groupId)
                    .partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS);
            return offsets.entrySet().stream()
                    .filter(e -> topic.equals(e.getKey().topic()) && e.getValue() != null)
                    .mapToLong(e -> e.getValue().offset())
                    .sum();
        } catch (Exception ex) {
            throw new IllegalStateException("Failed querying Kafka consumer offsets", ex);
        }
    }

    private void assertDltExceptionHeadersPresent(ConsumerRecord<String, String> record, Class<?> expectedCause) {
        Header origTopic = record.headers().lastHeader("kafka_dlt-original-topic");
        Header exFqcn = record.headers().lastHeader("kafka_dlt-exception-fqcn");
        Header exMsg = record.headers().lastHeader("kafka_dlt-exception-message");
        assertThat(origTopic).isNotNull();
        assertThat(new String(origTopic.value(), StandardCharsets.UTF_8)).isEqualTo(KafkaTopics.SHOW_CREATED);
        assertThat(exFqcn).isNotNull();
        assertThat(exMsg).isNotNull();
        if (expectedCause != null) {
            String fqcn = new String(exFqcn.value(), StandardCharsets.UTF_8);
            assertThat(fqcn).containsAnyOf(expectedCause.getName(), "ListenerExecutionFailedException");
        }
    }

    private void awaitCondition(Duration timeout, Supplier<Boolean> condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (Boolean.TRUE.equals(condition.get())) {
                return;
            }
            Thread.sleep(100);
        }
        assertThat(condition.get()).isTrue();
    }

    private static class StubResponse {
        private final int statusCode;
        private final Supplier<String> bodySupplier;

        StubResponse(int statusCode, Supplier<String> bodySupplier) {
            this.statusCode = statusCode;
            this.bodySupplier = bodySupplier;
        }

        int statusCode() {
            return statusCode;
        }

        Supplier<String> bodySupplier() {
            return bodySupplier;
        }
    }

    private record StubSeat(String seatNumber, String rowLabel, int columnNumber, String seatTier, String defaultPrice) {
    }
}
