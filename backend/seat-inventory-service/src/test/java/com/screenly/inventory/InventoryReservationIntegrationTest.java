package com.screenly.inventory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.BookingCancelledEvent;
import com.screenly.common.event.payload.BookingExpiredEvent;
import com.screenly.common.event.payload.PaymentFailedEvent;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.InternalServiceAssertionService;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.inventory.dto.request.CreateReservationRequest;
import com.screenly.inventory.entity.OutboxEvent;
import com.screenly.inventory.entity.OutboxStatus;
import com.screenly.inventory.entity.ReservationStatus;
import com.screenly.inventory.entity.SeatReservation;
import com.screenly.inventory.entity.SeatStatus;
import com.screenly.inventory.entity.ShowInventory;
import com.screenly.inventory.entity.ShowInventoryStatus;
import com.screenly.inventory.entity.ShowSeat;
import com.screenly.inventory.event.InventoryOutboxRelay;
import com.screenly.inventory.event.KafkaTopicConfig;
import com.screenly.inventory.event.SeatReservationRequestedPayload;
import com.screenly.inventory.repository.OutboxEventRepository;
import com.screenly.inventory.repository.ProcessedEventRepository;
import com.screenly.inventory.repository.SeatReservationRepository;
import com.screenly.inventory.repository.ShowInventoryRepository;
import com.screenly.inventory.repository.ShowSeatRepository;
import com.screenly.inventory.service.SeatReservationService;
import com.screenly.inventory.service.impl.RedisSeatLockService;
import com.screenly.inventory.service.impl.SeatReservationExpirationExecutor;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class InventoryReservationIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("screenly_inventory")
            .withUsername("screenly")
            .withPassword("test_pg_pass");

    @Container
    static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379);

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"));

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
        registry.add("screenly.scheduling.enabled", () -> "false");
        registry.add("screenly.catalog.base-url", () -> "http://localhost:8082");
        registry.add("screenly.internal-auth.secret", () -> "test-pg-internal-auth-secret-minimum-32-chars!!");
        registry.add("screenly.internal-service-auth.secret", () -> "test-pg-internal-service-secret-min-32-chars!!");
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private InternalServiceAssertionService serviceAssertionService;

    @Autowired
    private InternalIdentityAssertionService userAssertionService;

    @Autowired
    private ShowInventoryRepository showInventoryRepository;

    @Autowired
    private ShowSeatRepository showSeatRepository;

    @Autowired
    private SeatReservationRepository seatReservationRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private SeatReservationService seatReservationService;

    @Autowired
    private SeatReservationExpirationExecutor expirationExecutor;

    @Autowired
    private InventoryOutboxRelay outboxRelay;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @BeforeEach
    void resetState() {
        jdbcTemplate.execute("""
                TRUNCATE TABLE seat_reservation_items, show_seats, seat_reservations,
                show_inventories, outbox_events, processed_events CASCADE
                """);
        redisTemplate.getConnectionFactory().getConnection().serverCommands().flushAll();
        for (MessageListenerContainer container : kafkaListenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, 3);
        }
    }

    @Test
    void concurrentAttemptsToReserveOverlappingSeatsAllowSingleWinnerWithoutPartialLocks() throws Exception {
        UUID showId = seedActiveShow("A1", "A2", "A3");
        UUID booking1 = UUID.randomUUID();
        UUID booking2 = UUID.randomUUID();

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch gate = new CountDownLatch(1);
        List<Callable<Integer>> tasks = List.of(
                () -> {
                    gate.await(5, TimeUnit.SECONDS);
                    return performSignedPost("/api/inventory/reservations",
                            new CreateReservationRequest(booking1, showId, List.of("A1", "A2"), 300),
                            "key-" + booking1).getResponse().getStatus();
                },
                () -> {
                    gate.await(5, TimeUnit.SECONDS);
                    return performSignedPost("/api/inventory/reservations",
                            new CreateReservationRequest(booking2, showId, List.of("A2", "A3"), 300),
                            "key-" + booking2).getResponse().getStatus();
                }
        );

        List<Integer> statuses = new ArrayList<>();
        try {
            List<Future<Integer>> futures = pool.invokeAll(List.of(
                    () -> {
                        gate.countDown();
                        return tasks.get(0).call();
                    },
                    () -> {
                        gate.countDown();
                        return tasks.get(1).call();
                    }
            ));
            for (Future<Integer> future : futures) {
                statuses.add(future.get(15, TimeUnit.SECONDS));
            }
        } finally {
            pool.shutdownNow();
        }

        assertThat(statuses).containsExactlyInAnyOrder(201, 409);
        assertThat(seatReservationRepository.count()).isEqualTo(1);
        UUID winner = seatReservationRepository.findAll().get(0).getBookingId();
        assertThat(winner).isIn(booking1, booking2);

        if (winner.equals(booking1)) {
            assertThat(showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A3").orElseThrow().getStatus())
                    .isEqualTo(SeatStatus.AVAILABLE);
            assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A3"))).isNull();
            assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A1")))
                    .isEqualTo(booking1.toString());
        } else {
            assertThat(showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A1").orElseThrow().getStatus())
                    .isEqualTo(SeatStatus.AVAILABLE);
            assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A1"))).isNull();
            assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A3")))
                    .isEqualTo(booking2.toString());
        }
    }

    @Test
    void atomicMultiSeatIdempotencyConfirmReleaseAndSecurityBoundaries() throws Exception {
        UUID showId = seedActiveShow("A1", "A2", "A3");
        UUID booking1 = UUID.randomUUID();
        UUID booking2 = UUID.randomUUID();

        // 1. Reserve A1 cleanly (201)
        performSignedPostMvc("/api/inventory/reservations",
                new CreateReservationRequest(booking1, showId, List.of("A1"), 300),
                "idem-1")
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.data.status").value("RESERVED"))
                .andExpect(jsonPath("$.data.reservedSeats[0]").value("A1"));

        // 2. Duplicate identical retry returns 200 OK replay
        performSignedPostMvc("/api/inventory/reservations",
                new CreateReservationRequest(booking1, showId, List.of("A1"), 300),
                "idem-1")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.bookingId").value(booking1.toString()))
                .andExpect(jsonPath("$.data.status").value("RESERVED"));

        // 3. Reusing idem-1 for different booking/seats -> 409 IDEMPOTENCY_KEY_REUSED
        performSignedPostMvc("/api/inventory/reservations",
                new CreateReservationRequest(booking2, showId, List.of("A2"), 300),
                "idem-1")
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("IDEMPOTENCY_KEY_REUSED"));

        // 4. All-or-nothing: booking2 requesting [A2, A1] fails 409 and leaves A2 AVAILABLE in both Redis and PostgreSQL
        performSignedPostMvc("/api/inventory/reservations",
                new CreateReservationRequest(booking2, showId, List.of("A2", "A1"), 300),
                "idem-2")
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("SEATS_UNAVAILABLE"));
        assertThat(showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A2").orElseThrow().getStatus())
                .isEqualTo(SeatStatus.AVAILABLE);
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A2"))).isNull();

        // 5. Security boundaries: missing auth (401), user-only auth (403), invalid sig (401)
        mockMvc.perform(get("/api/inventory/reservations/{bookingId}", booking1))
                .andExpect(status().isUnauthorized());

        String userToken = userAssertionService.sign(UUID.randomUUID(), "ADMIN", "admin@screenly.dev",
                "GET", "/api/inventory/reservations/" + booking1);
        mockMvc.perform(get("/api/inventory/reservations/{bookingId}", booking1)
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, userToken))
                .andExpect(status().isForbidden());

        // 6. Valid service GET lookup -> 200 RESERVED
        performSignedGetMvc("/api/inventory/reservations/" + booking1)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("RESERVED"))
                .andExpect(jsonPath("$.data.reservedSeats[0]").value("A1"));

        // 7. Confirm transitions LOCKED -> BOOKED and cleans Redis key; releasing CONFIRMED fails 409
        performSignedPostMvc("/api/inventory/reservations/" + booking1 + "/confirm",
                new com.screenly.inventory.dto.request.ConfirmReservationRequest("TXN-9001"),
                "confirm-" + booking1)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("CONFIRMED"));

        assertThat(showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A1").orElseThrow().getStatus())
                .isEqualTo(SeatStatus.BOOKED);
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A1"))).isNull();

        performSignedPostMvc("/api/inventory/reservations/" + booking1 + "/release",
                new com.screenly.inventory.dto.request.ReleaseReservationRequest("Late cancel"),
                "release-" + booking1)
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("SEAT_RESERVATION_CONFIRMED"));

        // 8. Reserve A2 -> Release A2 -> Verify AVAILABLE + idempotent repeat release + 404 unknown
        UUID booking3 = UUID.randomUUID();
        performSignedPostMvc("/api/inventory/reservations",
                new CreateReservationRequest(booking3, showId, List.of("A2"), 300),
                "idem-3")
                .andExpect(status().isCreated());
        performSignedPostMvc("/api/inventory/reservations/" + booking3 + "/release",
                new com.screenly.inventory.dto.request.ReleaseReservationRequest("User cancelled"),
                "rel-3")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("RELEASED"));
        assertThat(showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A2").orElseThrow().getStatus())
                .isEqualTo(SeatStatus.AVAILABLE);
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A2"))).isNull();

        performSignedPostMvc("/api/inventory/reservations/" + booking3 + "/release",
                new com.screenly.inventory.dto.request.ReleaseReservationRequest("Repeat release"),
                "rel-3")
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("RELEASED"));

        performSignedPostMvc("/api/inventory/reservations/" + UUID.randomUUID() + "/release",
                new com.screenly.inventory.dto.request.ReleaseReservationRequest("Missing"),
                null)
                .andExpect(status().isNotFound());
    }

    @Test
    void concurrentIdenticalRetryPreservesWinnerRedisLockAndReturns200Replay() throws Exception {
        UUID showId = seedActiveShow("A1");
        UUID bookingId = UUID.randomUUID();

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch gate = new CountDownLatch(1);
        List<Integer> statuses = new ArrayList<>();
        try {
            Future<Integer> f1 = pool.submit(() -> {
                gate.await(5, TimeUnit.SECONDS);
                return performSignedPost("/api/inventory/reservations",
                        new CreateReservationRequest(bookingId, showId, List.of("A1"), 300),
                        "same-key").getResponse().getStatus();
            });
            Future<Integer> f2 = pool.submit(() -> {
                gate.await(5, TimeUnit.SECONDS);
                return performSignedPost("/api/inventory/reservations",
                        new CreateReservationRequest(bookingId, showId, List.of("A1"), 300),
                        "same-key").getResponse().getStatus();
            });
            gate.countDown();
            statuses.add(f1.get(15, TimeUnit.SECONDS));
            statuses.add(f2.get(15, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }

        assertThat(statuses).containsExactlyInAnyOrder(201, 200);
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A1")))
                .isEqualTo(bookingId.toString());
        assertThat(redisTemplate.getExpire(RedisSeatLockService.lockKey(showId, "A1")))
                .isNotNull().isGreaterThan(100L);
    }

    @Test
    void concurrentSameBookingIdMismatchedSeatsAndIdempotencyKeyPreventOrphanRedisLocks() throws Exception {
        UUID showId = seedActiveShow("A1", "A2", "A3", "A4", "A5");

        // 1. Concurrent same bookingId with disjoint mismatched seats [A1] vs [A2] -> loser A2 MUST NOT leave orphan Redis lock
        UUID b1 = UUID.randomUUID();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch gate1 = new CountDownLatch(1);
        List<Integer> s1 = new ArrayList<>();
        try {
            Future<Integer> f1 = pool.submit(() -> {
                gate1.await(5, TimeUnit.SECONDS);
                return performSignedPost("/api/inventory/reservations",
                        new CreateReservationRequest(b1, showId, List.of("A1"), 300),
                        "k-disjoint").getResponse().getStatus();
            });
            Future<Integer> f2 = pool.submit(() -> {
                gate1.await(5, TimeUnit.SECONDS);
                return performSignedPost("/api/inventory/reservations",
                        new CreateReservationRequest(b1, showId, List.of("A2"), 300),
                        "k-disjoint").getResponse().getStatus();
            });
            gate1.countDown();
            s1.add(f1.get(15, TimeUnit.SECONDS));
            s1.add(f2.get(15, TimeUnit.SECONDS));
        } finally {
            pool.shutdownNow();
        }
        assertThat(s1).containsExactlyInAnyOrder(201, 409);
        var winnerRes1 = seatReservationRepository.findWithItemsByBookingId(b1).orElseThrow();
        String winningSeat1 = winnerRes1.getItems().get(0).getSeatNumber();
        String losingSeat1 = "A1".equals(winningSeat1) ? "A2" : "A1";
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, winningSeat1)))
                .isEqualTo(b1.toString());
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, losingSeat1)))
                .isNull();

        // 2. Concurrent same bookingId with overlapping mismatched seats [A3] vs [A3, A4] -> A4 MUST NOT leak and winner's A3 remains intact
        UUID b2 = UUID.randomUUID();
        ExecutorService pool2 = Executors.newFixedThreadPool(2);
        CountDownLatch gate2 = new CountDownLatch(1);
        List<Integer> s2 = new ArrayList<>();
        try {
            Future<Integer> f1 = pool2.submit(() -> {
                gate2.await(5, TimeUnit.SECONDS);
                return performSignedPost("/api/inventory/reservations",
                        new CreateReservationRequest(b2, showId, List.of("A3"), 300),
                        "k-overlap").getResponse().getStatus();
            });
            Future<Integer> f2 = pool2.submit(() -> {
                gate2.await(5, TimeUnit.SECONDS);
                return performSignedPost("/api/inventory/reservations",
                        new CreateReservationRequest(b2, showId, List.of("A3", "A4"), 300),
                        "k-overlap").getResponse().getStatus();
            });
            gate2.countDown();
            s2.add(f1.get(15, TimeUnit.SECONDS));
            s2.add(f2.get(15, TimeUnit.SECONDS));
        } finally {
            pool2.shutdownNow();
        }
        assertThat(s2).containsExactlyInAnyOrder(201, 409);
        var winnerRes2 = seatReservationRepository.findWithItemsByBookingId(b2).orElseThrow();
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A3")))
                .isEqualTo(b2.toString());
        if (winnerRes2.getItems().size() == 1) {
            assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A4"))).isNull();
        }

        // 3. Concurrent same bookingId with identical seat [A5] but DIFFERENT Idempotency-Key -> 201 + 409, A5 lock preserved with full TTL
        UUID b3 = UUID.randomUUID();
        ExecutorService pool3 = Executors.newFixedThreadPool(2);
        CountDownLatch gate3 = new CountDownLatch(1);
        List<Integer> s3 = new ArrayList<>();
        try {
            Future<Integer> f1 = pool3.submit(() -> {
                gate3.await(5, TimeUnit.SECONDS);
                return performSignedPost("/api/inventory/reservations",
                        new CreateReservationRequest(b3, showId, List.of("A5"), 300),
                        "idem-alpha").getResponse().getStatus();
            });
            Future<Integer> f2 = pool3.submit(() -> {
                gate3.await(5, TimeUnit.SECONDS);
                return performSignedPost("/api/inventory/reservations",
                        new CreateReservationRequest(b3, showId, List.of("A5"), 300),
                        "idem-beta").getResponse().getStatus();
            });
            gate3.countDown();
            s3.add(f1.get(15, TimeUnit.SECONDS));
            s3.add(f2.get(15, TimeUnit.SECONDS));
        } finally {
            pool3.shutdownNow();
        }
        assertThat(s3).containsExactlyInAnyOrder(201, 409);
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A5")))
                .isEqualTo(b3.toString());
        assertThat(redisTemplate.getExpire(RedisSeatLockService.lockKey(showId, "A5")))
                .isNotNull().isGreaterThan(100L);
    }

    @Test
    void dbRollbackCompensatesRedisAndStaleReleasedRedisKeyDoesNotBlockNextReservation() throws Exception {
        UUID showId = seedActiveShow("A1", "A2");
        UUID failedBooking = UUID.randomUUID();

        // 1. Trigger a PostgreSQL failure inside reservation transaction AFTER Redis Lua lock acquisition
        jdbcTemplate.execute("""
                CREATE OR REPLACE FUNCTION fail_reservation_insert() RETURNS TRIGGER AS $$
                BEGIN
                    IF NEW.booking_id = '%s'::uuid THEN
                        RAISE EXCEPTION 'Simulated Postgres failure during reservation insert';
                    END IF;
                    RETURN NEW;
                END;
                $$ LANGUAGE plpgsql
                """.formatted(failedBooking));
        jdbcTemplate.execute("""
                CREATE TRIGGER trg_fail_reservation_insert
                BEFORE INSERT ON seat_reservations
                FOR EACH ROW EXECUTE FUNCTION fail_reservation_insert()
                """);

        try {
            assertThatThrownBy(() -> seatReservationService.reserveSeats(
                    new CreateReservationRequest(failedBooking, showId, List.of("A1", "A2"), 300),
                    "fail-key",
                    "corr-fail"))
                    .isInstanceOf(RuntimeException.class);
        } finally {
            jdbcTemplate.execute("DROP TRIGGER IF EXISTS trg_fail_reservation_insert ON seat_reservations");
            jdbcTemplate.execute("DROP FUNCTION IF EXISTS fail_reservation_insert()");
        }

        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A1"))).isNull();
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A2"))).isNull();
        assertThat(seatReservationRepository.count()).isZero();

        // 2. Create & release bookingReleased, then re-inject stale Redis key simulating a missed Redis DEL during outage
        UUID bookingReleased = UUID.randomUUID();
        seatReservationService.reserveSeats(
                new CreateReservationRequest(bookingReleased, showId, List.of("A1"), 300), "rel-ok", "corr-1");
        seatReservationService.releaseReservation(bookingReleased, "Released", "corr-1");

        redisTemplate.opsForValue().set(
                RedisSeatLockService.lockKey(showId, "A1"),
                bookingReleased.toString(),
                Duration.ofMinutes(5)
        );

        // New valid booking for A1 detects DB state RELEASED + AVAILABLE, cleans stale Redis key, and succeeds
        UUID nextBooking = UUID.randomUUID();
        SeatReservationService.ReserveOutcome outcome = seatReservationService.reserveSeats(
                new CreateReservationRequest(nextBooking, showId, List.of("A1"), 300), "next-ok", "corr-2");
        assertThat(outcome.reservation().status()).isEqualTo("RESERVED");
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A1")))
                .isEqualTo(nextBooking.toString());
    }

    @Test
    void expiryConcurrencyOutboxKafkaPublishingAndConfirmVsExpiryRaceAreConsistent() throws Exception {
        UUID showId = seedActiveShow("A1", "A2", "A3");

        // 1. Seed two overdue RESERVED bookings + Redis locks and test concurrent expiry sweeper workers
        UUID overdue1 = UUID.randomUUID();
        UUID overdue2 = UUID.randomUUID();
        seatReservationService.reserveSeats(new CreateReservationRequest(overdue1, showId, List.of("A1"), 300), "o1", "c1");
        seatReservationService.reserveSeats(new CreateReservationRequest(overdue2, showId, List.of("A2"), 300), "o2", "c2");
        Instant past = Instant.now().minusSeconds(60).truncatedTo(ChronoUnit.MILLIS);
        jdbcTemplate.update("UPDATE seat_reservations SET expires_at = ? WHERE booking_id IN (?, ?)",
                Timestamp.from(past), overdue1, overdue2);
        jdbcTemplate.update("UPDATE show_seats SET lock_expires_at = ? WHERE locked_by_booking_id IN (?, ?)",
                Timestamp.from(past), overdue1, overdue2);

        // Confirming an already-expired reservation before sweeper runs must fail with 409 RESERVATION_EXPIRED
        assertThatThrownBy(() -> seatReservationService.confirmReservation(overdue1, "TXN-LATE", "corr-exp"))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("expired");

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch gate = new CountDownLatch(1);
        int totalExpired;
        try {
            Future<Integer> w1 = pool.submit(() -> {
                gate.await(5, TimeUnit.SECONDS);
                return expirationExecutor.processDueExpirations(10);
            });
            Future<Integer> w2 = pool.submit(() -> {
                gate.await(5, TimeUnit.SECONDS);
                return expirationExecutor.processDueExpirations(10);
            });
            gate.countDown();
            totalExpired = w1.get(15, TimeUnit.SECONDS) + w2.get(15, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        assertThat(totalExpired).isEqualTo(2);
        assertThat(seatReservationRepository.findByBookingId(overdue1).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.EXPIRED);
        assertThat(seatReservationRepository.findByBookingId(overdue2).orElseThrow().getStatus())
                .isEqualTo(ReservationStatus.EXPIRED);
        assertThat(showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A1").orElseThrow().getStatus())
                .isEqualTo(SeatStatus.AVAILABLE);
        assertThat(redisTemplate.opsForValue().get(RedisSeatLockService.lockKey(showId, "A1"))).isNull();

        // Outbox relay publishes SeatsExpiredEvent to Kafka cleanly
        outboxRelay.publishPendingEvents();
        try (KafkaConsumer<String, String> expiredConsumer = createConsumer(KafkaTopics.SEATS_EXPIRED)) {
            List<ConsumerRecord<String, String>> records = awaitRecords(expiredConsumer, 2, Duration.ofSeconds(15));
            assertThat(records).extracting(ConsumerRecord::key)
                    .containsExactlyInAnyOrder(overdue1.toString(), overdue2.toString());
        }

        // 2. Concurrent confirm vs expiry race on A3: row lock strictly prevents split-brain
        UUID raceBooking = UUID.randomUUID();
        seatReservationService.reserveSeats(new CreateReservationRequest(raceBooking, showId, List.of("A3"), 300), "race", "c-race");

        ExecutorService racePool = Executors.newFixedThreadPool(2);
        CountDownLatch raceGate = new CountDownLatch(1);
        try {
            Future<?> confirmFuture = racePool.submit(() -> {
                raceGate.await(5, TimeUnit.SECONDS);
                try {
                    seatReservationService.confirmReservation(raceBooking, "TXN-RACE", "corr-race");
                } catch (ConflictException ignored) {
                    // Valid if expiry wins first
                }
                return null;
            });
            Future<?> expireFuture = racePool.submit(() -> {
                raceGate.await(5, TimeUnit.SECONDS);
                expirationExecutor.processDueExpirations(10);
                return null;
            });
            raceGate.countDown();
            confirmFuture.get(15, TimeUnit.SECONDS);
            expireFuture.get(15, TimeUnit.SECONDS);
        } finally {
            racePool.shutdownNow();
        }

        SeatReservation finalRace = seatReservationRepository.findByBookingId(raceBooking).orElseThrow();
        ShowSeat finalSeat = showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A3").orElseThrow();
        if (finalRace.getStatus() == ReservationStatus.CONFIRMED) {
            assertThat(finalSeat.getStatus()).isEqualTo(SeatStatus.BOOKED);
        } else {
            assertThat(finalRace.getStatus()).isEqualTo(ReservationStatus.EXPIRED);
            assertThat(finalSeat.getStatus()).isEqualTo(SeatStatus.AVAILABLE);
        }
    }

    @Test
    void asyncKafkaReservationLifecycleAndOutOfOrderEventsNeverCorruptConfirmedOrSeatState() throws Exception {
        UUID showId = seedActiveShow("A1", "A2", "A3");
        UUID asyncBooking = UUID.randomUUID();
        UUID requestEventId = UUID.randomUUID();

        EventEnvelope<SeatReservationRequestedPayload> reqEnvelope = new EventEnvelope<>(
                requestEventId,
                "SeatReservationRequestedEvent",
                "corr-async-1",
                Instant.now(),
                "booking-service",
                new SeatReservationRequestedPayload(
                        asyncBooking,
                        "SCR-20261216-ASYNC1",
                        UUID.randomUUID(),
                        "async@screenly.dev",
                        showId,
                        List.of("A1", "A2"),
                        new BigDecimal("500.00"),
                        "INR",
                        Instant.now().plusSeconds(300)
                )
        );
        String reqJson = objectMapper.writeValueAsString(reqEnvelope);

        try (KafkaConsumer<String, String> reservedConsumer = createConsumer(KafkaTopics.SEATS_RESERVED);
             KafkaConsumer<String, String> failedConsumer = createConsumer(KafkaTopics.SEATS_RESERVATION_FAILED)) {

            kafkaTemplate.send(KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC, asyncBooking.toString(), reqJson)
                    .get(10, TimeUnit.SECONDS);

            awaitCondition(Duration.ofSeconds(15), () -> processedEventRepository.existsById(requestEventId)
                    && seatReservationRepository.findByBookingId(asyncBooking).isPresent());

            // Duplicate delivery ignored
            kafkaTemplate.send(KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC, asyncBooking.toString(), reqJson)
                    .get(10, TimeUnit.SECONDS);

            outboxRelay.publishPendingEvents();
            List<ConsumerRecord<String, String>> reservedRecords = awaitRecords(reservedConsumer, 1, Duration.ofSeconds(15));
            JsonNode reservedJson = objectMapper.readTree(reservedRecords.get(0).value());
            assertThat(reservedJson.get("payload").get("bookingId").asText()).isEqualTo(asyncBooking.toString());
            assertThat(reservedJson.get("payload").get("seatNumbers").size()).isEqualTo(2);
            assertThat(outboxEventRepository.findAll()).hasSize(1);

            // Second async booking colliding on A2 emits SeatsReservationFailedEvent
            UUID conflictBooking = UUID.randomUUID();
            UUID conflictEventId = UUID.randomUUID();
            EventEnvelope<SeatReservationRequestedPayload> conflictEnv = new EventEnvelope<>(
                    conflictEventId,
                    "SeatReservationRequestedEvent",
                    "corr-async-fail",
                    Instant.now(),
                    "booking-service",
                    new SeatReservationRequestedPayload(
                            conflictBooking,
                            "SCR-20261216-FAIL1",
                            UUID.randomUUID(),
                            "fail@screenly.dev",
                            showId,
                            List.of("A2", "A3"),
                            new BigDecimal("500.00"),
                            "INR",
                            Instant.now().plusSeconds(300)
                    )
            );
            kafkaTemplate.send(KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC,
                    conflictBooking.toString(), objectMapper.writeValueAsString(conflictEnv)).get(10, TimeUnit.SECONDS);

            awaitCondition(Duration.ofSeconds(15), () -> processedEventRepository.existsById(conflictEventId));
            outboxRelay.publishPendingEvents();

            List<ConsumerRecord<String, String>> failedRecords = awaitRecords(failedConsumer, 1, Duration.ofSeconds(15));
            JsonNode failedJson = objectMapper.readTree(failedRecords.get(0).value());
            assertThat(failedJson.get("payload").get("bookingId").asText()).isEqualTo(conflictBooking.toString());
            assertThat(failedJson.get("payload").get("conflictingSeats"))
                    .extracting(JsonNode::asText)
                    .containsExactly("A2");
            assertThat(showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A3").orElseThrow().getStatus())
                    .isEqualTo(SeatStatus.AVAILABLE);

            // Confirm asyncBooking, then deliver delayed BookingCancelledEvent, BookingExpiredEvent, and PaymentFailedEvent
            seatReservationService.confirmReservation(asyncBooking, "TXN-CONF", "corr-conf");
            UUID lateCancelId = UUID.randomUUID();
            UUID lateExpireId = UUID.randomUUID();
            UUID latePayFailId = UUID.randomUUID();

            kafkaTemplate.send(KafkaTopics.BOOKING_CANCELLED, asyncBooking.toString(),
                    objectMapper.writeValueAsString(new EventEnvelope<>(
                            lateCancelId, "BookingCancelledEvent", "c-1", Instant.now(), "booking-service",
                            new BookingCancelledEvent(asyncBooking, "SCR-1", UUID.randomUUID(), "u@screenly.dev",
                                    showId, List.of("A1", "A2"), "Late cancel", Instant.now())
                    ))).get(10, TimeUnit.SECONDS);
            kafkaTemplate.send(KafkaTopics.BOOKING_EXPIRED, asyncBooking.toString(),
                    objectMapper.writeValueAsString(new EventEnvelope<>(
                            lateExpireId, "BookingExpiredEvent", "c-2", Instant.now(), "booking-service",
                            new BookingExpiredEvent(asyncBooking, "SCR-1", UUID.randomUUID(), "u@screenly.dev",
                                    showId, Instant.now())
                    ))).get(10, TimeUnit.SECONDS);
            kafkaTemplate.send(KafkaTopics.PAYMENT_FAILED, asyncBooking.toString(),
                    objectMapper.writeValueAsString(new EventEnvelope<>(
                            latePayFailId, "PaymentFailedEvent", "c-3", Instant.now(), "payment-service",
                            new PaymentFailedEvent(UUID.randomUUID(), asyncBooking, "SCR-1", UUID.randomUUID(), "u@screenly.dev",
                                    new BigDecimal("500.00"), "INR", "Late failure", Instant.now())
                    ))).get(10, TimeUnit.SECONDS);

            awaitCondition(Duration.ofSeconds(15), () -> processedEventRepository.existsById(lateCancelId)
                    && processedEventRepository.existsById(lateExpireId)
                    && processedEventRepository.existsById(latePayFailId));

            // Confirmed booking and BOOKED seats remain intact
            assertThat(seatReservationRepository.findByBookingId(asyncBooking).orElseThrow().getStatus())
                    .isEqualTo(ReservationStatus.CONFIRMED);
            assertThat(showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A1").orElseThrow().getStatus())
                    .isEqualTo(SeatStatus.BOOKED);
            assertThat(showSeatRepository.findByShowShowIdAndSeatNumber(showId, "A2").orElseThrow().getStatus())
                    .isEqualTo(SeatStatus.BOOKED);
        }
    }

    private UUID seedActiveShow(String... seatNumbers) {
        UUID showId = UUID.randomUUID();
        ShowInventory show = showInventoryRepository.saveAndFlush(ShowInventory.builder()
                .showId(showId)
                .eventId(UUID.randomUUID())
                .screenId(UUID.randomUUID())
                .showStartTime(Instant.now().plus(2, ChronoUnit.DAYS).truncatedTo(ChronoUnit.MILLIS))
                .totalSeats(seatNumbers.length)
                .status(ShowInventoryStatus.ACTIVE)
                .build());

        List<ShowSeat> seats = new ArrayList<>();
        for (int i = 0; i < seatNumbers.length; i++) {
            seats.add(ShowSeat.builder()
                    .show(show)
                    .seatNumber(seatNumbers[i])
                    .rowLabel("A")
                    .columnNumber(i + 1)
                    .seatTier("REGULAR")
                    .price(new BigDecimal("250.00"))
                    .status(SeatStatus.AVAILABLE)
                    .build());
        }
        showSeatRepository.saveAllAndFlush(seats);
        return showId;
    }

    private MvcResult performSignedPost(String path, Object body, String idempotencyKey) throws Exception {
        return performSignedPostMvc(path, body, idempotencyKey).andReturn();
    }

    private org.springframework.test.web.servlet.ResultActions performSignedPostMvc(
            String path,
            Object body,
            String idempotencyKey
    ) throws Exception {
        String signed = serviceAssertionService.sign("booking-service", "POST", path);
        var builder = post(path)
                .contentType(MediaType.APPLICATION_JSON)
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, signed)
                .content(objectMapper.writeValueAsString(body));
        if (idempotencyKey != null) {
            builder.header("Idempotency-Key", idempotencyKey);
        }
        return mockMvc.perform(builder);
    }

    private org.springframework.test.web.servlet.ResultActions performSignedGetMvc(String path) throws Exception {
        String signed = serviceAssertionService.sign("booking-service", "GET", path);
        return mockMvc.perform(get(path)
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, signed));
    }

    private KafkaConsumer<String, String> createConsumer(String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "inv-test-consumer-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(topic));
        return consumer;
    }

    private List<ConsumerRecord<String, String>> awaitRecords(
            KafkaConsumer<String, String> consumer,
            int expectedCount,
            Duration timeout
    ) {
        List<ConsumerRecord<String, String>> collected = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline && collected.size() < expectedCount) {
            ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(200));
            for (ConsumerRecord<String, String> record : polled) {
                collected.add(record);
            }
        }
        assertThat(collected).hasSizeGreaterThanOrEqualTo(expectedCount);
        return collected;
    }

    private void awaitCondition(Duration timeout, Supplier<Boolean> condition) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (Boolean.TRUE.equals(condition.get())) {
                return;
            }
            Thread.onSpinWait();
        }
        assertThat(condition.get()).isTrue();
    }
}
