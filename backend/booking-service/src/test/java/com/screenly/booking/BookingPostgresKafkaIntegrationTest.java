package com.screenly.booking;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.booking.client.CatalogClient;
import com.screenly.booking.client.PaymentClient;
import com.screenly.booking.client.CatalogSeatTemplateDto;
import com.screenly.booking.client.CatalogShowDto;
import com.screenly.booking.client.InventoryReservationStatus;
import com.screenly.booking.client.SeatInventoryClient;
import com.screenly.booking.client.SeatReleaseOutcome;
import com.screenly.booking.client.SeatReservationLookupResult;
import com.screenly.booking.client.SeatReservationRequest;
import com.screenly.booking.client.SeatReservationResponse;
import com.screenly.booking.dto.request.CancelBookingRequest;
import com.screenly.booking.dto.request.CreateBookingRequest;
import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.dto.response.BookingSeatResponse;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingRecoveryTask;
import com.screenly.booking.entity.BookingSeat;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.entity.OutboxEvent;
import com.screenly.booking.entity.OutboxStatus;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.entity.RecoveryTaskType;
import com.screenly.booking.entity.ReservationMode;
import com.screenly.booking.event.BookingOutboxRelay;
import com.screenly.booking.event.BookingSagaConsumer;
import com.screenly.booking.event.KafkaTopicConfig;
import com.screenly.booking.repository.BookingRecoveryTaskRepository;
import com.screenly.booking.repository.BookingRepository;
import com.screenly.booking.repository.OutboxEventRepository;
import com.screenly.booking.repository.ProcessedEventRepository;
import com.screenly.booking.service.BookingService;
import com.screenly.booking.service.impl.BookingExpirationScheduler;
import com.screenly.booking.service.impl.BookingReconciliationExecutor;
import com.screenly.booking.service.impl.BookingRecoveryScheduler;
import com.screenly.booking.service.impl.BookingServiceImpl;
import com.screenly.booking.service.impl.BookingStaleLockScheduler;
import com.screenly.booking.service.impl.BookingTransactionService;
import com.screenly.booking.service.impl.PaymentConfirmationExecutor;
import com.screenly.booking.service.impl.SeatReleaseExecutor;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.BookingCreatedEvent;
import com.screenly.common.event.payload.PaymentFailedEvent;
import com.screenly.common.event.payload.PaymentSuccessEvent;
import com.screenly.common.event.payload.SeatsExpiredEvent;
import com.screenly.common.event.payload.SeatsReservationFailedEvent;
import com.screenly.common.event.payload.SeatsReservedEvent;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.TooManyRequestsException;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.booking.exception.DownstreamServiceException;
import jakarta.persistence.EntityManagerFactory;
import org.hibernate.SessionFactory;
import org.hibernate.stat.Statistics;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@Import(ManualSchedulingTestConfig.class)
class BookingPostgresKafkaIntegrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("screenly_bookings")
            .withUsername("screenly")
            .withPassword("test_pg_pass");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"));

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("screenly.scheduling.enabled", () -> "true");
        registry.add("screenly.outbox.poll-interval-ms", () -> "600000");
        registry.add("screenly.booking.expiry-poll-interval-ms", () -> "600000");
        registry.add("screenly.booking.recovery.poll-interval-ms", () -> "600000");
        registry.add("screenly.booking.reconciliation.poll-interval-ms", () -> "600000");
        registry.add("screenly.outbox.batch-size", () -> "10");
        registry.add("screenly.outbox.lease-duration-ms", () -> "30000");
        registry.add("screenly.internal-auth.secret", () -> "test-pg-internal-auth-secret-minimum-32-chars!!");
        registry.add("screenly.internal-service-auth.secret", () -> "test-pg-internal-service-secret-min-32-chars!!");
        registry.add("screenly.booking.max-active-per-user", () -> "3");
    }

    @MockitoBean
    private CatalogClient catalogClient;

    @MockitoBean
    private SeatInventoryClient seatInventoryClient;

    @MockitoBean
    private PaymentClient paymentClient;

    @Autowired
    private BookingServiceImpl bookingService;

    @Autowired
    private BookingTransactionService transactionService;

    @Autowired
    private BookingOutboxRelay outboxRelay;

    @Autowired
    private BookingExpirationScheduler expirationScheduler;

    @Autowired
    private BookingRecoveryScheduler recoveryScheduler;

    @Autowired
    private BookingStaleLockScheduler staleLockScheduler;

    @Autowired
    private BookingReconciliationExecutor reconciliationExecutor;

    @Autowired
    private SeatReleaseExecutor seatReleaseExecutor;

    @Autowired
    private PaymentConfirmationExecutor paymentConfirmationExecutor;

    @Autowired
    private BookingSagaConsumer sagaConsumer;

    @Autowired
    private BookingRepository bookingRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private BookingRecoveryTaskRepository recoveryTaskRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private InternalIdentityAssertionService assertionService;

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    @BeforeEach
    void resetModeAndDatabase() {
        ReflectionTestUtils.setField(bookingService, "reservationMode", "SYNC_HTTP");
        org.mockito.Mockito.reset(paymentClient);
        when(paymentClient.triggerRefund(any(), any(), any()))
                .thenReturn(new PaymentClient.RefundTriggerResult(
                        PaymentClient.RefundTriggerOutcome.QUEUED_OR_IN_PROGRESS, "PENDING", null));
        transactionTemplate.executeWithoutResult(status -> {
            recoveryTaskRepository.deleteAllInBatch();
            outboxEventRepository.deleteAllInBatch();
            processedEventRepository.deleteAllInBatch();
            bookingRepository.deleteAll();
        });
    }

    @Test
    void syncHttpRejectionAndSuccessShouldNotEmitDuplicateReservationEventsWhileAsyncModeShould() {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        CatalogShowDto show = sampleShow(showId, screenId);

        when(catalogClient.getShow(eq(showId), any())).thenReturn(show);
        when(catalogClient.getScreenSeats(eq(screenId), any())).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", new BigDecimal("300.00")),
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A2", "A", 2, "REGULAR", new BigDecimal("300.00"))
        ));

        // 1. SYNC_HTTP 409 conflict leaves zero outbox events and marks booking FAILED
        when(seatInventoryClient.reserveSeats(any(), anyString(), any()))
                .thenThrow(new ConflictException("SEATS_UNAVAILABLE", "Seat A1 taken"));

        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")),
                userId, "sync-fail@screenly.dev", "sync-conflict-1", "corr-sync-fail"))
                .isInstanceOf(ConflictException.class);

        Booking failed = bookingRepository.findWithSeatsByUserIdAndIdempotencyKey(userId, "sync-conflict-1").orElseThrow();
        assertThat(failed.getStatus()).isEqualTo(BookingStatus.FAILED);
        assertThat(outboxFor(failed.getId())).isEmpty();

        // 2. SYNC_HTTP success emits BookingCreatedEvent lifecycle fact only (never SeatReservationRequestedEvent)
        doAnswer(inv -> {
            SeatReservationRequest req = inv.getArgument(0);
            return new SeatReservationResponse(req.bookingId(), req.showId(), "RESERVED", req.seatNumbers(), Instant.now().plusSeconds(300));
        }).when(seatInventoryClient).reserveSeats(any(), anyString(), any());

        BookingService.CreateBookingResult syncOk = bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")),
                userId, "sync-ok@screenly.dev", "sync-ok-1", "corr-sync-ok"
        );
        assertThat(syncOk.booking().status()).isEqualTo(BookingStatus.AWAITING_PAYMENT);
        assertThat(bookingRepository.findById(syncOk.booking().id()).orElseThrow().getReservationMode())
                .isEqualTo(ReservationMode.SYNC_HTTP);
        assertThat(outboxFor(syncOk.booking().id()))
                .extracting(OutboxEvent::getTopic)
                .containsExactly(KafkaTopics.BOOKING_CREATED);

        // 3. ASYNC_EVENT mode emits dedicated SeatReservationRequestedEvent and skips synchronous HTTP call
        ReflectionTestUtils.setField(bookingService, "reservationMode", "ASYNC_EVENT");
        BookingService.CreateBookingResult asyncRes = bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A2")),
                userId, "async@screenly.dev", "async-ok-1", "corr-async"
        );
        assertThat(asyncRes.booking().status()).isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(bookingRepository.findById(asyncRes.booking().id()).orElseThrow().getReservationMode())
                .isEqualTo(ReservationMode.ASYNC_EVENT);
        assertThat(outboxFor(asyncRes.booking().id()))
                .extracting(OutboxEvent::getTopic)
                .containsExactly(KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC);
        verify(seatInventoryClient, times(2)).reserveSeats(any(), anyString(), any());
    }

    @Test
    void concurrentIdempotencyRequestsOnPostgresShouldCreateSingleBookingAndSingleReservation() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        when(catalogClient.getShow(eq(showId), any())).thenReturn(sampleShow(showId, screenId));
        when(catalogClient.getScreenSeats(eq(screenId), any())).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "C1", "C", 1, "VIP", new BigDecimal("500.00"))
        ));
        when(seatInventoryClient.reserveSeats(any(), anyString(), any()))
                .thenAnswer(inv -> {
                    Thread.sleep(100);
                    SeatReservationRequest req = inv.getArgument(0);
                    return new SeatReservationResponse(req.bookingId(), req.showId(), "RESERVED", req.seatNumbers(), Instant.now().plusSeconds(300));
                });

        String key = "pg-concurrent-idem-" + UUID.randomUUID();
        int threads = 4;
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        List<Future<BookingService.CreateBookingResult>> futures = new ArrayList<>();

        for (int i = 0; i < threads; i++) {
            futures.add(pool.submit(() -> {
                ready.countDown();
                start.await(5, TimeUnit.SECONDS);
                return bookingService.createBooking(
                        new CreateBookingRequest(showId, List.of("C1")),
                        userId,
                        "idem@screenly.dev",
                        key,
                        "corr-idem"
                );
            }));
        }
        ready.await(5, TimeUnit.SECONDS);
        start.countDown();

        List<UUID> returnedIds = new ArrayList<>();
        for (Future<BookingService.CreateBookingResult> future : futures) {
            returnedIds.add(future.get(15, TimeUnit.SECONDS).booking().id());
        }
        pool.shutdownNow();

        assertThat(new HashSet<>(returnedIds)).hasSize(1);
        verify(seatInventoryClient, times(1)).reserveSeats(any(), anyString(), any());

        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("C9")),
                userId, "idem@screenly.dev", key, "corr-mismatch"))
                .isInstanceOf(ConflictException.class);
    }

    @Test
    void cancellationDuringInflightReservationShouldCompensateAndReturnConflict() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        when(catalogClient.getShow(eq(showId), any())).thenReturn(sampleShow(showId, screenId));
        when(catalogClient.getScreenSeats(eq(screenId), any())).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "D1", "D", 1, "REGULAR", new BigDecimal("300.00"))
        ));

        CountDownLatch reserveEntered = new CountDownLatch(1);
        CountDownLatch allowReserveFinish = new CountDownLatch(1);
        when(seatInventoryClient.reserveSeats(any(), anyString(), any()))
                .thenAnswer(inv -> {
                    SeatReservationRequest req = inv.getArgument(0);
                    reserveEntered.countDown();
                    allowReserveFinish.await(5, TimeUnit.SECONDS);
                    return new SeatReservationResponse(req.bookingId(), req.showId(), "RESERVED", req.seatNumbers(), Instant.now().plusSeconds(300));
                });

        String key = "inflight-cancel-key-" + UUID.randomUUID();
        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<BookingService.CreateBookingResult> createFuture = pool.submit(() ->
                bookingService.createBooking(
                        new CreateBookingRequest(showId, List.of("D1")),
                        userId, "race@screenly.dev", key, "corr-race"
                ));

        assertThat(reserveEntered.await(5, TimeUnit.SECONDS)).isTrue();
        Booking inFlight = bookingRepository.findWithSeatsByUserIdAndIdempotencyKey(userId, key).orElseThrow();

        // 1st release during cancel arrives before reserve completes -> ALREADY_ABSENT -> SUCCEEDED;
        // 2nd release after late reserve completes -> reopened to PENDING -> RELEASED -> SUCCEEDED
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(inFlight.getId()), any(), eq("release-" + inFlight.getId()), any()))
                .thenReturn(SeatReleaseOutcome.ALREADY_ABSENT)
                .thenReturn(SeatReleaseOutcome.RELEASED);

        bookingService.cancelBooking(inFlight.getId(), null, userId, false, "corr-cancel");
        allowReserveFinish.countDown();

        assertThatThrownBy(() -> createFuture.get(10, TimeUnit.SECONDS))
                .hasCauseInstanceOf(ConflictException.class);
        pool.shutdownNow();

        verify(seatInventoryClient).releaseSeatsWithOutcome(eq(inFlight.getId()), any(), eq("release-" + inFlight.getId()), eq("corr-cancel"));
        verify(seatInventoryClient).releaseSeatsWithOutcome(eq(inFlight.getId()), any(), eq("release-" + inFlight.getId()), eq("corr-race"));
        assertThat(bookingRepository.findById(inFlight.getId()).orElseThrow().getStatus()).isEqualTo(BookingStatus.CANCELLED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(inFlight.getId(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
    }

    @Test
    void concurrentPostgresSkipLockedLeaseRecoveryAndKafkaConsumerIdempotencyWithDltShouldWork() throws Exception {
        // Seed 3 PENDING outbox events to prove concurrent PostgreSQL FOR UPDATE SKIP LOCKED skips held locks
        List<UUID> seedIds = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            UUID bId = UUID.randomUUID();
            String payload = objectMapper.writeValueAsString(EventEnvelope.create(
                    "BookingCreatedEvent", "corr-skip-" + i, "booking-service",
                    new BookingCreatedEvent(bId, "SCR-SKIP-" + i, UUID.randomUUID(), "skip@screenly.dev",
                            UUID.randomUUID(), List.of("E" + i), new BigDecimal("300.00"), "INR", Instant.now().plusSeconds(300))
            ));
            OutboxEvent saved = outboxEventRepository.saveAndFlush(OutboxEvent.builder()
                    .aggregateType("Booking")
                    .aggregateId(bId.toString())
                    .eventType("BookingCreatedEvent")
                    .topic(KafkaTopics.BOOKING_CREATED)
                    .payload(payload)
                    .status(OutboxStatus.PENDING)
                    .retryCount(0)
                    .build());
            seedIds.add(saved.getId());
        }

        // Seed 1 PROCESSING event with an expired lease to verify crash/lease recovery preserves original eventId
        EventEnvelope<BookingCreatedEvent> leaseEnv = EventEnvelope.create(
                "BookingCreatedEvent", "corr-lease", "booking-service",
                new BookingCreatedEvent(UUID.randomUUID(), "SCR-LEASE-01", UUID.randomUUID(), "lease@screenly.dev",
                        UUID.randomUUID(), List.of("F1"), new BigDecimal("300.00"), "INR", Instant.now().plusSeconds(300))
        );
        OutboxEvent staleLease = outboxEventRepository.saveAndFlush(OutboxEvent.builder()
                .aggregateType("Booking")
                .aggregateId(leaseEnv.payload().bookingId().toString())
                .eventType("BookingCreatedEvent")
                .topic(KafkaTopics.BOOKING_CREATED)
                .payload(objectMapper.writeValueAsString(leaseEnv))
                .status(OutboxStatus.PROCESSING)
                .lockedUntil(Instant.now().minusSeconds(60))
                .retryCount(1)
                .build());

        CountDownLatch tx1Locked = new CountDownLatch(1);
        CountDownLatch releaseTx1 = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        Future<List<UUID>> tx1Claimed = pool.submit(() -> transactionTemplate.execute(status -> {
            List<OutboxEvent> locked = outboxEventRepository.claimPendingBatch(2);
            List<UUID> ids = locked.stream().map(OutboxEvent::getId).toList();
            tx1Locked.countDown();
            try {
                releaseTx1.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return ids;
        }));

        assertThat(tx1Locked.await(5, TimeUnit.SECONDS)).isTrue();
        // Second concurrent worker must skip the 2 rows held by TX1, plus claim the 3rd PENDING and stale leased row
        List<BookingOutboxRelay.ClaimedOutboxEvent> worker2Claimed = outboxRelay.claimNextBatch();
        releaseTx1.countDown();

        List<UUID> worker1Ids = tx1Claimed.get(5, TimeUnit.SECONDS);
        List<UUID> worker2Ids = worker2Claimed.stream().map(BookingOutboxRelay.ClaimedOutboxEvent::id).toList();
        assertThat(worker1Ids).hasSize(2);
        assertThat(worker2Ids).doesNotContainAnyElementsOf(worker1Ids);
        assertThat(worker2Ids).contains(staleLease.getId());

        // Return worker2's claimed rows to PENDING (via expired lease) and relay everything cleanly to Kafka
        transactionTemplate.executeWithoutResult(status -> {
            for (UUID id : worker2Ids) {
                OutboxEvent e = outboxEventRepository.findById(id).orElseThrow();
                e.setStatus(OutboxStatus.PROCESSING);
                e.setLockedUntil(Instant.now().minusSeconds(5));
                outboxEventRepository.save(e);
            }
        });

        outboxRelay.publishPendingEvents();

        for (UUID id : seedIds) {
            assertThat(outboxEventRepository.findById(id).orElseThrow().getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        }
        assertThat(outboxEventRepository.findById(staleLease.getId()).orElseThrow().getStatus()).isEqualTo(OutboxStatus.PUBLISHED);

        List<String> createdMessages = pollTopic(KafkaTopics.BOOKING_CREATED, 4);
        assertThat(createdMessages).anyMatch(msg -> msg.contains(leaseEnv.eventId().toString()) && msg.contains("SCR-LEASE-01"));

        // Verify concurrent duplicate ProcessedEvent insert via ON CONFLICT DO NOTHING does not fail or hit DLT
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        BookingResponse sagaBooking = transactionService.createPendingBooking(
                "SCR-20261214-SAGA", userId, "saga@screenly.dev", null, null,
                sampleShow(showId, UUID.randomUUID()),
                List.of(BookingSeat.builder().seatNumber("G1").seatTier("VIP").price(new BigDecimal("450.00")).build()),
                new BigDecimal("450.00"), Instant.now().plusSeconds(300), true, "corr-saga"
        );

        EventEnvelope<SeatsReservedEvent> reservedEnv = EventEnvelope.create(
                "SeatsReservedEvent", "corr-saga", "seat-inventory-service",
                new SeatsReservedEvent(sagaBooking.id(), "SCR-20261214-SAGA", userId, "saga@screenly.dev",
                        showId, List.of("G1"), new BigDecimal("450.00"), "INR", Instant.now().plusSeconds(295))
        );
        String reservedJson = objectMapper.writeValueAsString(reservedEnv);

        CountDownLatch dupReady = new CountDownLatch(2);
        CountDownLatch dupGo = new CountDownLatch(1);
        Callable<Void> duplicateCall = () -> {
            dupReady.countDown();
            dupGo.await(5, TimeUnit.SECONDS);
            sagaConsumer.onSeatsReserved(reservedJson);
            return null;
        };
        Future<Void> f1 = pool.submit(duplicateCall);
        Future<Void> f2 = pool.submit(duplicateCall);
        assertThat(dupReady.await(5, TimeUnit.SECONDS)).isTrue();
        dupGo.countDown();
        f1.get(10, TimeUnit.SECONDS);
        f2.get(10, TimeUnit.SECONDS);
        pool.shutdownNow();

        assertThat(processedEventRepository.existsByEventId(reservedEnv.eventId())).isTrue();
        assertThat(bookingRepository.findById(sagaBooking.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.AWAITING_PAYMENT);

        // Verify SeatsExpiredEvent transition
        EventEnvelope<SeatsExpiredEvent> expiredEnv = EventEnvelope.create(
                "SeatsExpiredEvent", "corr-saga", "seat-inventory-service",
                new SeatsExpiredEvent(sagaBooking.id(), showId, List.of("G1"), Instant.now())
        );
        kafkaTemplate.send(KafkaTopics.SEATS_EXPIRED, sagaBooking.id().toString(), objectMapper.writeValueAsString(expiredEnv)).get();
        awaitCondition(() -> bookingRepository.findById(sagaBooking.id()).orElseThrow().getStatus() == BookingStatus.EXPIRED,
                Duration.ofSeconds(15));

        // Verify malformed JSON goes to DLT while valid concurrent duplicates did not
        String poison = "{invalid-json-payload";
        kafkaTemplate.send(KafkaTopics.SEATS_RESERVED, "poison-key", poison).get();
        List<String> dltMessages = pollTopic(KafkaTopics.SEATS_RESERVED + KafkaTopics.DLT_SUFFIX, 1);
        assertThat(dltMessages).containsExactly(poison);
    }

    @Test
    void flywayV1ToV3UpgradeDefaultsAndPostgresRecoveryTaskSkipLockedShouldWork() throws Exception {
        // 1. Verify V1 -> V2 -> V3 migration on real PostgreSQL 16 backfills existing rows with SYNC_HTTP
        String upgradeSchema = "flyway_v3_upgrade_test";
        jdbcTemplate.execute("DROP SCHEMA IF EXISTS " + upgradeSchema + " CASCADE");
        jdbcTemplate.execute("CREATE SCHEMA " + upgradeSchema);
        try {
            Flyway toV2 = Flyway.configure()
                    .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                    .schemas(upgradeSchema)
                    .locations("classpath:db/migration")
                    .target("2")
                    .load();
            toV2.migrate();

            UUID legacyId = UUID.randomUUID();
            jdbcTemplate.update(
                    "INSERT INTO " + upgradeSchema + ".bookings "
                            + "(id, booking_reference, user_id, user_email, show_id, event_id, event_title, "
                            + "venue_name, screen_name, show_start_time, total_amount, currency, status, "
                            + "expires_at, version, created_at, updated_at) "
                            + "VALUES (?, 'SCR-LEGACY-01', ?, 'legacy@screenly.dev', ?, ?, 'Classic Show', "
                            + "'Hall', 'Audi 1', NOW() + INTERVAL '2 hours', 250.00, 'INR', 'AWAITING_PAYMENT', "
                            + "NOW() + INTERVAL '5 minutes', 0, NOW(), NOW())",
                    legacyId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID()
            );

            Flyway toV3 = Flyway.configure()
                    .dataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())
                    .schemas(upgradeSchema)
                    .locations("classpath:db/migration")
                    .target("3")
                    .load();
            toV3.migrate();

            String migratedMode = jdbcTemplate.queryForObject(
                    "SELECT reservation_mode FROM " + upgradeSchema + ".bookings WHERE id = ?",
                    String.class,
                    legacyId
            );
            assertThat(migratedMode).isEqualTo("SYNC_HTTP");
        } finally {
            jdbcTemplate.execute("DROP SCHEMA IF EXISTS " + upgradeSchema + " CASCADE");
        }

        // 2. Verify PostgreSQL FOR UPDATE SKIP LOCKED claim on booking_recovery_tasks
        Instant now = Instant.now();
        List<UUID> dueIds = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            Booking b = bookingRepository.saveAndFlush(Booking.builder()
                    .bookingReference("SCR-REC-PG-" + i)
                    .userId(UUID.randomUUID())
                    .userEmail("rec@screenly.dev")
                    .showId(UUID.randomUUID())
                    .eventId(UUID.randomUUID())
                    .eventTitle("Recovery Show")
                    .venueName("Arena")
                    .screenName("Audi 1")
                    .showStartTime(now.plus(2, ChronoUnit.HOURS))
                    .totalAmount(new BigDecimal("300.00"))
                    .currency("INR")
                    .status(BookingStatus.CANCELLED)
                    .reservationMode(ReservationMode.SYNC_HTTP)
                    .expiresAt(now.plusSeconds(300))
                    .build());
            BookingRecoveryTask task = recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                    .bookingId(b.getId())
                    .taskType(RecoveryTaskType.SEAT_RELEASE)
                    .idempotencyKey("release-" + b.getId())
                    .status(RecoveryTaskStatus.PENDING)
                    .nextAttemptAt(now.minusSeconds(10 - i))
                    .build());
            dueIds.add(task.getId());
        }

        Booking futureBooking = bookingRepository.saveAndFlush(Booking.builder()
                .bookingReference("SCR-REC-PG-FUT")
                .userId(UUID.randomUUID())
                .userEmail("rec@screenly.dev")
                .showId(UUID.randomUUID())
                .eventId(UUID.randomUUID())
                .eventTitle("Future Show")
                .venueName("Arena")
                .screenName("Audi 1")
                .showStartTime(now.plus(2, ChronoUnit.HOURS))
                .totalAmount(new BigDecimal("300.00"))
                .currency("INR")
                .status(BookingStatus.PENDING_SEAT_LOCK)
                .reservationMode(ReservationMode.ASYNC_EVENT)
                .expiresAt(now.plusSeconds(300))
                .build());
        BookingRecoveryTask futureTask = recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(futureBooking.getId())
                .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                .idempotencyKey("reconcile-" + futureBooking.getId())
                .status(RecoveryTaskStatus.PENDING)
                .nextAttemptAt(now.plusSeconds(120))
                .build());

        CountDownLatch tx1Locked = new CountDownLatch(1);
        CountDownLatch releaseTx1 = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        Future<List<UUID>> worker1 = pool.submit(() -> transactionTemplate.execute(status -> {
            List<BookingRecoveryTask> claimed = recoveryTaskRepository.claimDuePendingBatch(
                    RecoveryTaskType.SEAT_RELEASE.name(), now, 2);
            tx1Locked.countDown();
            try {
                releaseTx1.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return claimed.stream().map(BookingRecoveryTask::getId).toList();
        }));

        assertThat(tx1Locked.await(5, TimeUnit.SECONDS)).isTrue();
        List<UUID> worker2Ids = transactionTemplate.execute(status ->
                recoveryTaskRepository.claimDuePendingBatch(RecoveryTaskType.SEAT_RELEASE.name(), now, 5).stream()
                        .map(BookingRecoveryTask::getId)
                        .toList());
        releaseTx1.countDown();

        List<UUID> worker1Ids = worker1.get(5, TimeUnit.SECONDS);
        pool.shutdownNow();

        assertThat(worker1Ids).hasSize(2);
        assertThat(worker2Ids).hasSize(1);
        assertThat(worker2Ids).doesNotContainAnyElementsOf(worker1Ids);
        assertThat(worker2Ids).doesNotContain(futureTask.getId());
        Set<UUID> allClaimed = new HashSet<>(worker1Ids);
        allClaimed.addAll(worker2Ids);
        assertThat(allClaimed).containsExactlyInAnyOrderElementsOf(dueIds);

        // Verify lease-owned conditional updates on real PostgreSQL 16
        UUID claimedId = worker2Ids.getFirst();
        Instant pgLease = Instant.now().truncatedTo(ChronoUnit.MILLIS).plusSeconds(60);
        transactionTemplate.executeWithoutResult(status -> {
            BookingRecoveryTask task = recoveryTaskRepository.findById(claimedId).orElseThrow();
            task.setStatus(RecoveryTaskStatus.PROCESSING);
            task.setLockedUntil(pgLease);
            recoveryTaskRepository.save(task);
        });
        Integer wrongLease = transactionTemplate.execute(status ->
                recoveryTaskRepository.markSucceededIfProcessingOwned(claimedId, pgLease.plusSeconds(1), Instant.now()));
        Integer rightLease = transactionTemplate.execute(status ->
                recoveryTaskRepository.markSucceededIfProcessingOwned(claimedId, pgLease, Instant.now()));
        assertThat(wrongLease).isZero();
        assertThat(rightLease).isEqualTo(1);
        assertThat(recoveryTaskRepository.findById(claimedId).orElseThrow().getStatus())
                .isEqualTo(RecoveryTaskStatus.SUCCEEDED);
    }

    @Test
    void concurrentPostgresExpirationAndDurableRecoveryWithCrashLeaseAndRetryShouldWork() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        // Seed 3 overdue AWAITING_PAYMENT bookings + 1 overdue CONFIRMED booking
        List<UUID> overdueIds = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            Booking b = bookingRepository.saveAndFlush(Booking.builder()
                    .bookingReference("SCR-EXP-PG-" + i)
                    .userId(UUID.randomUUID())
                    .userEmail("exp" + i + "@screenly.dev")
                    .showId(UUID.randomUUID())
                    .eventId(UUID.randomUUID())
                    .eventTitle("Expired Show")
                    .venueName("Arena")
                    .screenName("Audi 1")
                    .showStartTime(now.plus(3, ChronoUnit.HOURS))
                    .totalAmount(new BigDecimal("350.00"))
                    .currency("INR")
                    .status(BookingStatus.AWAITING_PAYMENT)
                    .reservationMode(ReservationMode.SYNC_HTTP)
                    .expiresAt(now.minusSeconds(30 - i))
                    .build());
            overdueIds.add(b.getId());
        }

        Booking confirmedOverdue = bookingRepository.saveAndFlush(Booking.builder()
                .bookingReference("SCR-EXP-CONF")
                .userId(UUID.randomUUID())
                .userEmail("conf@screenly.dev")
                .showId(UUID.randomUUID())
                .eventId(UUID.randomUUID())
                .eventTitle("Confirmed Show")
                .venueName("Arena")
                .screenName("Audi 1")
                .showStartTime(now.plus(3, ChronoUnit.HOURS))
                .totalAmount(new BigDecimal("350.00"))
                .currency("INR")
                .status(BookingStatus.CONFIRMED)
                .reservationMode(ReservationMode.SYNC_HTTP)
                .expiresAt(now.minusSeconds(60))
                .build());

        // Hold TX1 locking 2 overdue rows while concurrent scheduler expires remaining eligible rows via SKIP LOCKED
        CountDownLatch tx1Locked = new CountDownLatch(1);
        CountDownLatch releaseTx1 = new CountDownLatch(1);
        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<List<UUID>> tx1IdsFuture = pool.submit(() -> transactionTemplate.execute(status -> {
            List<Booking> locked = bookingRepository.claimOverdueBookings(now, 2);
            tx1Locked.countDown();
            try {
                releaseTx1.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return locked.stream().map(Booking::getId).toList();
        }));

        assertThat(tx1Locked.await(5, TimeUnit.SECONDS)).isTrue();
        List<UUID> worker2ExpiredIds = transactionService.expireOverdueBatch(10);
        releaseTx1.countDown();

        List<UUID> tx1Ids = tx1IdsFuture.get(5, TimeUnit.SECONDS);
        pool.shutdownNow();

        assertThat(tx1Ids).hasSize(2);
        assertThat(worker2ExpiredIds).hasSize(1);
        assertThat(worker2ExpiredIds).doesNotContainAnyElementsOf(tx1Ids);
        assertThat(worker2ExpiredIds).doesNotContain(confirmedOverdue.getId());
        assertThat(bookingRepository.findById(confirmedOverdue.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.CONFIRMED);

        // Expire remaining 2 overdue bookings and verify retry + crash lease recovery + 409 conflict handling
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(overdueIds.get(0)), any(), anyString(), any()))
                .thenThrow(new DownstreamServiceException("503 during initial expiry"))
                .thenReturn(SeatReleaseOutcome.RELEASED);
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(overdueIds.get(1)), any(), anyString(), any()))
                .thenThrow(new ConflictException("SEAT_RESERVATION_CONFIRMED", "Confirmed in inventory"));

        expirationScheduler.expireOverdueBookings();

        // booking 0 -> PENDING backoff (retryCount 1); booking 1 -> permanent FAILED on 409; booking 2 -> pending immediate claim -> let recovery handle
        BookingRecoveryTask task0AfterFirstFail = recoveryTaskRepository
                .findByBookingIdAndTaskType(overdueIds.get(0), RecoveryTaskType.SEAT_RELEASE).orElseThrow();
        assertThat(task0AfterFirstFail.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(task0AfterFirstFail.getRetryCount()).isEqualTo(1);
        assertThat(task0AfterFirstFail.getNextAttemptAt()).isAfter(Instant.now());

        BookingRecoveryTask task1Conflict = recoveryTaskRepository
                .findByBookingIdAndTaskType(overdueIds.get(1), RecoveryTaskType.SEAT_RELEASE).orElseThrow();
        assertThat(task1Conflict.getStatus()).isEqualTo(RecoveryTaskStatus.FAILED);

        // Simulate crash on booking 2's SEAT_RELEASE task (PROCESSING with expired lease), and advance task 0's retry window
        BookingRecoveryTask task2Crashed = recoveryTaskRepository
                .findByBookingIdAndTaskType(overdueIds.get(2), RecoveryTaskType.SEAT_RELEASE).orElseThrow();
        task2Crashed.setStatus(RecoveryTaskStatus.PROCESSING);
        task2Crashed.setLockedUntil(Instant.now().truncatedTo(ChronoUnit.MILLIS).minusSeconds(30));
        recoveryTaskRepository.saveAndFlush(task2Crashed);

        task0AfterFirstFail.setNextAttemptAt(Instant.now().truncatedTo(ChronoUnit.MILLIS).minusSeconds(1));
        recoveryTaskRepository.saveAndFlush(task0AfterFirstFail);

        when(seatInventoryClient.releaseSeatsWithOutcome(eq(overdueIds.get(2)), any(), anyString(), any()))
                .thenReturn(SeatReleaseOutcome.ALREADY_ABSENT);

        recoveryScheduler.processDueRecoveryTasks();

        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(overdueIds.get(0), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(overdueIds.get(2), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(bookingRepository.findById(confirmedOverdue.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.CONFIRMED);
    }

    @Test
    void taskTypeIsolationConcurrentReconcileDiscoveryLeaseRollbackRacesAndLateKafkaCompensation() throws Exception {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        // 1. Starvation prevention: 15 due STALE_LOCK_RECONCILE tasks (older) cannot starve 2 due SEAT_RELEASE tasks
        for (int i = 0; i < 15; i++) {
            Booking stale = saveBooking("SCR-STARVE-R-" + i, BookingStatus.PENDING_SEAT_LOCK, ReservationMode.SYNC_HTTP, now.plusSeconds(300));
            recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                    .bookingId(stale.getId())
                    .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                    .idempotencyKey("reconcile-" + stale.getId())
                    .status(RecoveryTaskStatus.PENDING)
                    .nextAttemptAt(now.minusSeconds(120 - i))
                    .build());
        }
        List<UUID> releaseBookingIds = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            Booking cancelled = saveBooking("SCR-STARVE-S-" + i, BookingStatus.CANCELLED, ReservationMode.SYNC_HTTP, now.plusSeconds(300));
            releaseBookingIds.add(cancelled.getId());
            recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                    .bookingId(cancelled.getId())
                    .taskType(RecoveryTaskType.SEAT_RELEASE)
                    .idempotencyKey("release-" + cancelled.getId())
                    .reason("Cancelled")
                    .status(RecoveryTaskStatus.PENDING)
                    .nextAttemptAt(now.minusSeconds(5))
                    .build());
            when(seatInventoryClient.releaseSeatsWithOutcome(eq(cancelled.getId()), any(), anyString(), any()))
                    .thenReturn(SeatReleaseOutcome.RELEASED);
        }

        recoveryScheduler.processDueRecoveryTasks();

        for (UUID releaseBookingId : releaseBookingIds) {
            assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(releaseBookingId, RecoveryTaskType.SEAT_RELEASE)
                    .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        }
        assertThat(recoveryTaskRepository.findByStatusOrderByNextAttemptAtAsc(
                RecoveryTaskStatus.PENDING, org.springframework.data.domain.PageRequest.of(0, 30)))
                .hasSize(15)
                .allMatch(t -> t.getTaskType() == RecoveryTaskType.STALE_LOCK_RECONCILE);

        // 2. Concurrent discovery across 2 instances + SKIP LOCKED claim on STALE_LOCK_RECONCILE
        recoveryTaskRepository.deleteAllInBatch();
        bookingRepository.deleteAll();

        List<UUID> discoveredIds = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            Booking b = saveBooking("SCR-DISC-PG-" + i, BookingStatus.PENDING_SEAT_LOCK, ReservationMode.SYNC_HTTP, now.plusSeconds(300));
            jdbcTemplate.update("UPDATE bookings SET created_at = ? WHERE id = ?",
                    Timestamp.from(now.minusSeconds(60)), b.getId());
            discoveredIds.add(b.getId());
        }

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch startDiscovery = new CountDownLatch(1);
        Callable<Integer> discoverTask = () -> {
            assertThat(startDiscovery.await(5, TimeUnit.SECONDS)).isTrue();
            return transactionService.discoverStalePendingLockBookings(20000L, 10, 8);
        };
        Future<Integer> d1 = pool.submit(discoverTask);
        Future<Integer> d2 = pool.submit(discoverTask);
        startDiscovery.countDown();
        assertThat(d1.get(5, TimeUnit.SECONDS) + d2.get(5, TimeUnit.SECONDS)).isEqualTo(4);

        // Hold TX1 locking 2 STALE_LOCK_RECONCILE tasks while Worker 2 claims remaining 2 via SKIP LOCKED
        CountDownLatch claimLocked = new CountDownLatch(1);
        CountDownLatch releaseClaim = new CountDownLatch(1);
        Future<List<UUID>> claimW1 = pool.submit(() -> transactionTemplate.execute(status -> {
            List<BookingRecoveryTask> claimed = recoveryTaskRepository.claimDuePendingBatch(
                    RecoveryTaskType.STALE_LOCK_RECONCILE.name(), Instant.now().plusSeconds(1), 2);
            claimLocked.countDown();
            try {
                releaseClaim.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
            return claimed.stream().map(BookingRecoveryTask::getBookingId).toList();
        }));
        assertThat(claimLocked.await(5, TimeUnit.SECONDS)).isTrue();
        List<UUID> claimW2 = transactionTemplate.execute(status ->
                recoveryTaskRepository.claimDuePendingBatch(
                                RecoveryTaskType.STALE_LOCK_RECONCILE.name(), Instant.now().plusSeconds(1), 10)
                        .stream().map(BookingRecoveryTask::getBookingId).toList());
        releaseClaim.countDown();
        List<UUID> w1Bookings = claimW1.get(5, TimeUnit.SECONDS);
        pool.shutdownNow();

        assertThat(w1Bookings).hasSize(2);
        assertThat(claimW2).hasSize(2);
        assertThat(claimW2).doesNotContainAnyElementsOf(w1Bookings);

        // 3. Lease expiry + reclamation + stale worker TX2 rollback on PostgreSQL
        UUID leaseBookingId = discoveredIds.get(0);
        BookingRecoveryTask leaseTask = recoveryTaskRepository
                .findByBookingIdAndTaskType(leaseBookingId, RecoveryTaskType.STALE_LOCK_RECONCILE)
                .orElseThrow();
        Instant expiredLease = now.minusSeconds(15);
        leaseTask.setStatus(RecoveryTaskStatus.PROCESSING);
        leaseTask.setLockedUntil(expiredLease);
        recoveryTaskRepository.saveAndFlush(leaseTask);

        BookingTransactionService.ClaimedReconciliationTask staleWorkerView =
                new BookingTransactionService.ClaimedReconciliationTask(
                        leaseTask.getId(), leaseBookingId, leaseTask.getIdempotencyKey(),
                        ReservationMode.SYNC_HTTP, BookingStatus.PENDING_SEAT_LOCK,
                        now.minusSeconds(60), now.plusSeconds(300),
                        false, null, 0, null, List.of(), 0, 8, expiredLease
                );

        // Reclaim expired lease cleanly with Worker B
        BookingTransactionService.ReconciliationClaimBatch reclaimedBatch =
                transactionService.claimDueReconciliationTasks(10, 120000L);
        assertThat(reclaimedBatch.expiredLeaseRequeued()).isEqualTo(1);
        BookingTransactionService.ClaimedReconciliationTask reclaimedTask = reclaimedBatch.tasks().stream()
                .filter(t -> t.bookingId().equals(leaseBookingId))
                .findFirst().orElseThrow();
        assertThat(reclaimedTask.retryCount()).isEqualTo(1);

        // Stale Worker A wakes up and attempts TX2 -> must roll back cleanly without mutating Booking or Outbox
        when(seatInventoryClient.getReservationStatus(eq(leaseBookingId), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        leaseBookingId, UUID.randomUUID(), InventoryReservationStatus.RESERVED,
                        List.of("A1"), now.plusSeconds(250)
                ));
        reconciliationExecutor.reconcileClaimedTask(staleWorkerView);
        assertThat(bookingRepository.findById(leaseBookingId).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(outboxFor(leaseBookingId)).isEmpty();

        // Active Worker B applies outcome cleanly
        reconciliationExecutor.reconcileClaimedTask(reclaimedTask);
        assertThat(bookingRepository.findById(leaseBookingId).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.AWAITING_PAYMENT);

        // 4. Cancel / Expire vs Reconciliation race: RESERVED found for CANCELLED booking reopens SEAT_RELEASE
        UUID cancelRaceId = discoveredIds.get(1);
        BookingRecoveryTask cancelRaceTask = recoveryTaskRepository
                .findByBookingIdAndTaskType(cancelRaceId, RecoveryTaskType.STALE_LOCK_RECONCILE)
                .orElseThrow();
        Instant cancelLease = now.plusSeconds(120);
        cancelRaceTask.setStatus(RecoveryTaskStatus.PROCESSING);
        cancelRaceTask.setLockedUntil(cancelLease);
        recoveryTaskRepository.saveAndFlush(cancelRaceTask);
        BookingTransactionService.ClaimedReconciliationTask raceClaim =
                new BookingTransactionService.ClaimedReconciliationTask(
                        cancelRaceTask.getId(), cancelRaceId, cancelRaceTask.getIdempotencyKey(),
                        ReservationMode.SYNC_HTTP, BookingStatus.PENDING_SEAT_LOCK,
                        now.minusSeconds(60), now.plusSeconds(300),
                        false, null, 0, null, List.of(), 0, 8, cancelLease
                );

        when(seatInventoryClient.releaseSeatsWithOutcome(eq(cancelRaceId), any(), anyString(), any()))
                .thenReturn(SeatReleaseOutcome.ALREADY_ABSENT)
                .thenReturn(SeatReleaseOutcome.RELEASED);
        Booking raceBooking = bookingRepository.findById(cancelRaceId).orElseThrow();
        transactionService.cancelBooking(cancelRaceId, raceBooking.getUserId(), false, "User cancelled concurrently", "corr-race");
        // Initial cancel release succeeded (ALREADY_ABSENT) before reconciliation finished HTTP lookup
        seatReleaseExecutor.executeImmediateRelease(cancelRaceId, "corr-race");
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(cancelRaceId, RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);

        when(seatInventoryClient.getReservationStatus(eq(cancelRaceId), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        cancelRaceId, raceBooking.getShowId(), InventoryReservationStatus.RESERVED,
                        List.of("A1"), now.plusSeconds(250)
                ));
        reconciliationExecutor.reconcileClaimedTask(raceClaim);

        assertThat(bookingRepository.findById(cancelRaceId).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.CANCELLED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(cancelRaceId, RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        verify(seatInventoryClient, times(2)).releaseSeatsWithOutcome(eq(cancelRaceId), any(), eq("release-" + cancelRaceId), any());

        // 5. Real Kafka: late SeatsReservedEvent after SUCCEEDED SEAT_RELEASE reopens & releases once; duplicate is no-op
        Booking asyncCancelled = saveBooking("SCR-KAFKA-LATE", BookingStatus.PENDING_SEAT_LOCK, ReservationMode.ASYNC_EVENT, now.plusSeconds(300));
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(asyncCancelled.getId()), any(), anyString(), any()))
                .thenReturn(SeatReleaseOutcome.ALREADY_ABSENT)
                .thenReturn(SeatReleaseOutcome.RELEASED);
        transactionService.cancelBooking(asyncCancelled.getId(), asyncCancelled.getUserId(), false, "Cancel async", "corr-late-k");
        seatReleaseExecutor.executeImmediateRelease(asyncCancelled.getId(), "corr-late-k");
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(asyncCancelled.getId(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);

        EventEnvelope<SeatsReservedEvent> lateReservedEnvelope = EventEnvelope.create(
                "SeatsReservedEvent", "corr-late-k", "seat-inventory-service",
                new SeatsReservedEvent(
                        asyncCancelled.getId(), asyncCancelled.getBookingReference(), asyncCancelled.getUserId(),
                        asyncCancelled.getUserEmail(), asyncCancelled.getShowId(), List.of("A1"),
                        asyncCancelled.getTotalAmount(), "INR", now.plusSeconds(250)
                )
        );
        UUID reservedEventId = lateReservedEnvelope.eventId();
        String reservedPayload = objectMapper.writeValueAsString(lateReservedEnvelope);
        kafkaTemplate.send(KafkaTopics.SEATS_RESERVED, asyncCancelled.getId().toString(), reservedPayload).get(5, TimeUnit.SECONDS);
        kafkaTemplate.send(KafkaTopics.SEATS_RESERVED, asyncCancelled.getId().toString(), reservedPayload).get(5, TimeUnit.SECONDS);

        awaitCondition(() -> processedEventRepository.existsByEventId(reservedEventId), Duration.ofSeconds(15));
        awaitCondition(() -> {
            BookingRecoveryTask rt = recoveryTaskRepository
                    .findByBookingIdAndTaskType(asyncCancelled.getId(), RecoveryTaskType.SEAT_RELEASE)
                    .orElse(null);
            return rt != null && rt.getStatus() == RecoveryTaskStatus.SUCCEEDED;
        }, Duration.ofSeconds(10));

        assertThat(bookingRepository.findById(asyncCancelled.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.CANCELLED);
        assertThat(processedEventRepository.findByBookingIdOrderByProcessedAtAsc(asyncCancelled.getId()))
                .extracting(e -> e.getEventId())
                .containsExactly(reservedEventId);
        verify(seatInventoryClient, times(2)).releaseSeatsWithOutcome(
                eq(asyncCancelled.getId()), any(), eq("release-" + asyncCancelled.getId()), any());
    }

    @Test
    void terminalBookingsProcessedEventsAndAsyncDistinctionOnPostgresShouldWork() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        // 1. Terminal CANCELLED booking with processed SeatsReservedEvent and no SEAT_RELEASE yet -> creates & runs release
        Booking cancelled = saveBooking("SCR-TERM-CAN", BookingStatus.CANCELLED, ReservationMode.ASYNC_EVENT, now.plusSeconds(300));
        transactionTemplate.executeWithoutResult(s -> processedEventRepository.insertIfAbsent(
                UUID.randomUUID(), "SeatsReservedEvent", cancelled.getId(), now.minusSeconds(5)));
        createDueReconcileTask(cancelled.getId(), now.minusSeconds(1));

        // 2. Terminal EXPIRED booking whose prior SEAT_RELEASE succeeded BEFORE late SeatsReservedEvent -> reopens & runs release
        Booking expired = saveBooking("SCR-TERM-EXP", BookingStatus.EXPIRED, ReservationMode.ASYNC_EVENT, now.minusSeconds(60));
        recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(expired.getId())
                .taskType(RecoveryTaskType.SEAT_RELEASE)
                .idempotencyKey("release-" + expired.getId())
                .status(RecoveryTaskStatus.SUCCEEDED)
                .lastAttemptAt(now.minusSeconds(20))
                .nextAttemptAt(now.minusSeconds(20))
                .build());
        transactionTemplate.executeWithoutResult(s -> processedEventRepository.insertIfAbsent(
                UUID.randomUUID(), "SeatsReservedEvent", expired.getId(), now.minusSeconds(5)));
        createDueReconcileTask(expired.getId(), now.minusSeconds(1));

        // 3. Terminal FAILED booking with processed SeatsReservedEvent and no SEAT_RELEASE yet -> creates & runs release
        Booking failed = saveBooking("SCR-TERM-FAIL", BookingStatus.FAILED, ReservationMode.ASYNC_EVENT, now.plusSeconds(300));
        transactionTemplate.executeWithoutResult(s -> processedEventRepository.insertIfAbsent(
                UUID.randomUUID(), "SeatsReservedEvent", failed.getId(), now.minusSeconds(5)));
        createDueReconcileTask(failed.getId(), now.minusSeconds(1));

        // 4. Terminal CANCELLED booking with SeatsReservationFailedEvent ONLY -> no SEAT_RELEASE created
        Booking failedReplyTerminal = saveBooking("SCR-TERM-NO-REL", BookingStatus.CANCELLED, ReservationMode.ASYNC_EVENT, now.plusSeconds(300));
        transactionTemplate.executeWithoutResult(s -> processedEventRepository.insertIfAbsent(
                UUID.randomUUID(), "SeatsReservationFailedEvent", failedReplyTerminal.getId(), now.minusSeconds(5)));
        createDueReconcileTask(failedReplyTerminal.getId(), now.minusSeconds(1));

        // 5. Terminal CANCELLED booking whose SEAT_RELEASE already SUCCEEDED AFTER SeatsReservedEvent -> not duplicated/reopened
        Booking alreadyReleased = saveBooking("SCR-TERM-DONE", BookingStatus.CANCELLED, ReservationMode.ASYNC_EVENT, now.plusSeconds(300));
        transactionTemplate.executeWithoutResult(s -> processedEventRepository.insertIfAbsent(
                UUID.randomUUID(), "SeatsReservedEvent", alreadyReleased.getId(), now.minusSeconds(20)));
        recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(alreadyReleased.getId())
                .taskType(RecoveryTaskType.SEAT_RELEASE)
                .idempotencyKey("release-" + alreadyReleased.getId())
                .status(RecoveryTaskStatus.SUCCEEDED)
                .lastAttemptAt(now.minusSeconds(5))
                .nextAttemptAt(now.minusSeconds(5))
                .build());
        createDueReconcileTask(alreadyReleased.getId(), now.minusSeconds(1));

        when(seatInventoryClient.releaseSeatsWithOutcome(any(), any(), anyString(), any()))
                .thenReturn(SeatReleaseOutcome.RELEASED);

        reconciliationExecutor.processDueReconciliationBatch(15, 120000L);

        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(cancelled.getId(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(expired.getId(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(failed.getId(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(failedReplyTerminal.getId(), RecoveryTaskType.SEAT_RELEASE))
                .isEmpty();

        verify(seatInventoryClient, times(1)).releaseSeatsWithOutcome(eq(cancelled.getId()), any(), eq("release-" + cancelled.getId()), any());
        verify(seatInventoryClient, times(1)).releaseSeatsWithOutcome(eq(expired.getId()), any(), eq("release-" + expired.getId()), any());
        verify(seatInventoryClient, times(1)).releaseSeatsWithOutcome(eq(failed.getId()), any(), eq("release-" + failed.getId()), any());
        verify(seatInventoryClient, never()).releaseSeatsWithOutcome(eq(failedReplyTerminal.getId()), any(), any(), any());
        verify(seatInventoryClient, never()).releaseSeatsWithOutcome(eq(alreadyReleased.getId()), any(), any(), any());

        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(cancelled.getId(), RecoveryTaskType.STALE_LOCK_RECONCILE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(failedReplyTerminal.getId(), RecoveryTaskType.STALE_LOCK_RECONCILE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(alreadyReleased.getId(), RecoveryTaskType.STALE_LOCK_RECONCILE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);

        // 6. Real PostgreSQL processed_events.booking_id distinguishes SeatsReservationFailedEvent vs SeatsReservedEvent
        Booking pendingFailedReply = saveBooking("SCR-PG-EVF", BookingStatus.PENDING_SEAT_LOCK, ReservationMode.ASYNC_EVENT, now.plusSeconds(300));
        outboxEventRepository.saveAndFlush(OutboxEvent.builder()
                .aggregateType("Booking").aggregateId(pendingFailedReply.getId().toString())
                .eventType("SeatReservationRequestedEvent").topic(KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC)
                .payload("{}").status(OutboxStatus.PUBLISHED).retryCount(0).publishedAt(now.minusSeconds(10)).build());
        transactionTemplate.executeWithoutResult(s -> processedEventRepository.insertIfAbsent(
                UUID.randomUUID(), "SeatsReservationFailedEvent", pendingFailedReply.getId(), now.minusSeconds(2)));
        createDueReconcileTask(pendingFailedReply.getId(), now.minusSeconds(1));

        Booking pendingReservedReply = saveBooking("SCR-PG-EVR", BookingStatus.PENDING_SEAT_LOCK, ReservationMode.ASYNC_EVENT, now.plusSeconds(300));
        outboxEventRepository.saveAndFlush(OutboxEvent.builder()
                .aggregateType("Booking").aggregateId(pendingReservedReply.getId().toString())
                .eventType("SeatReservationRequestedEvent").topic(KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC)
                .payload("{}").status(OutboxStatus.PUBLISHED).retryCount(0).publishedAt(now.minusSeconds(10)).build());
        transactionTemplate.executeWithoutResult(s -> processedEventRepository.insertIfAbsent(
                UUID.randomUUID(), "SeatsReservedEvent", pendingReservedReply.getId(), now.minusSeconds(2)));
        createDueReconcileTask(pendingReservedReply.getId(), now.minusSeconds(1));

        when(seatInventoryClient.getReservationStatus(eq(pendingFailedReply.getId()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(pendingFailedReply.getId()));
        when(seatInventoryClient.getReservationStatus(eq(pendingReservedReply.getId()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(pendingReservedReply.getId()));

        reconciliationExecutor.processDueReconciliationBatch(15, 120000L);

        assertThat(bookingRepository.findById(pendingFailedReply.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.FAILED);
        assertThat(bookingRepository.findById(pendingReservedReply.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(pendingReservedReply.getId(), RecoveryTaskType.STALE_LOCK_RECONCILE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
    }

    @Test
    void activeBookingQuotaShouldBeAtomicUnderConcurrentPostgresRequestsAndPreserveIdempotency() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        CatalogShowDto show = sampleShow(showId, screenId);

        when(catalogClient.getShow(eq(showId), any())).thenReturn(show);
        when(catalogClient.getScreenSeats(eq(screenId), any())).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", new BigDecimal("300.00")),
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A2", "A", 2, "REGULAR", new BigDecimal("300.00"))
        ));
        when(seatInventoryClient.reserveSeats(any(SeatReservationRequest.class), any(), any()))
                .thenAnswer(invocation -> {
                    SeatReservationRequest req = invocation.getArgument(0);
                    return new SeatReservationResponse(
                            req.bookingId(), req.showId(), "RESERVED", req.seatNumbers(), Instant.now().plusSeconds(300)
                    );
                });
        when(seatInventoryClient.releaseSeatsWithOutcome(any(), any(), any(), any()))
                .thenReturn(SeatReleaseOutcome.RELEASED);

        // 1. 5 concurrent distinct bookings under max-active-per-user=3 -> 3 succeed, 2 rejected with 429
        record QuotaAttempt(String idempotencyKey, BookingResponse response, TooManyRequestsException error) {}
        ExecutorService executor = Executors.newFixedThreadPool(5);
        try {
            CountDownLatch ready = new CountDownLatch(5);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<QuotaAttempt>> futures = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                final String idemKey = "pg-quota-" + i;
                final List<String> seats = i % 2 == 0 ? List.of("A1") : List.of("A2");
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                    try {
                        BookingService.CreateBookingResult res = bookingService.createBooking(
                                new CreateBookingRequest(showId, seats), userId, "quota@screenly.dev", idemKey, "corr-quota"
                        );
                        return new QuotaAttempt(idemKey, res.booking(), null);
                    } catch (TooManyRequestsException ex) {
                        return new QuotaAttempt(idemKey, null, ex);
                    }
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            List<QuotaAttempt> created = new ArrayList<>();
            List<QuotaAttempt> rejected = new ArrayList<>();
            for (Future<QuotaAttempt> f : futures) {
                QuotaAttempt attempt = f.get(15, TimeUnit.SECONDS);
                if (attempt.response() != null) {
                    created.add(attempt);
                } else {
                    rejected.add(attempt);
                }
            }
            assertThat(created).hasSize(3);
            assertThat(rejected).hasSize(2);
            assertThat(rejected).allSatisfy(a -> assertThat(a.error().getErrorCode()).isEqualTo("ACTIVE_BOOKING_LIMIT_EXCEEDED"));
            assertThat(bookingRepository.countByUserIdAndStatusIn(
                    userId, List.of(BookingStatus.PENDING_SEAT_LOCK, BookingStatus.AWAITING_PAYMENT)))
                    .isEqualTo(3L);

            // 2. Idempotent replay of a winning key at full 3/3 quota succeeds and returns original booking
            QuotaAttempt firstWinner = created.getFirst();
            List<String> firstSeat = firstWinner.response().seats().stream().map(BookingSeatResponse::seatNumber).toList();
            BookingService.CreateBookingResult replayed = bookingService.createBooking(
                    new CreateBookingRequest(showId, firstSeat), userId, "quota@screenly.dev", firstWinner.idempotencyKey(), "corr-quota-replay"
            );
            assertThat(replayed.replayed()).isTrue();
            assertThat(replayed.booking().id()).isEqualTo(firstWinner.response().id());

            // Rejected request did not persist a booking under its key and still hits 429 at 3/3 quota
            String rejectedKey = rejected.getFirst().idempotencyKey();
            assertThat(bookingRepository.findWithSeatsByUserIdAndIdempotencyKey(userId, rejectedKey)).isEmpty();

            // 3. Cancel 1 booking -> releases quota so 1 more succeeds, and concurrent identical-key burst creates only 1
            bookingService.cancelBooking(firstWinner.response().id(), new CancelBookingRequest("Free quota"), userId, false, "corr-cancel");
            assertThat(bookingRepository.countByUserIdAndStatusIn(
                    userId, List.of(BookingStatus.PENDING_SEAT_LOCK, BookingStatus.AWAITING_PAYMENT)))
                    .isEqualTo(2L);

            CountDownLatch readySameKey = new CountDownLatch(4);
            CountDownLatch startSameKey = new CountDownLatch(1);
            List<Future<BookingResponse>> sameKeyFutures = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                sameKeyFutures.add(executor.submit(() -> {
                    readySameKey.countDown();
                    assertThat(startSameKey.await(5, TimeUnit.SECONDS)).isTrue();
                    return bookingService.createBooking(
                            new CreateBookingRequest(showId, List.of("A1")), userId, "quota@screenly.dev", "pg-quota-concurrent-replay", "corr-same-key"
                    ).booking();
                }));
            }
            assertThat(readySameKey.await(5, TimeUnit.SECONDS)).isTrue();
            startSameKey.countDown();

            Set<UUID> sameKeyIds = new HashSet<>();
            for (Future<BookingResponse> f : sameKeyFutures) {
                sameKeyIds.add(f.get(15, TimeUnit.SECONDS).id());
            }
            assertThat(sameKeyIds).hasSize(1);
            assertThat(bookingRepository.countByUserIdAndStatusIn(
                    userId, List.of(BookingStatus.PENDING_SEAT_LOCK, BookingStatus.AWAITING_PAYMENT)))
                    .isEqualTo(3L);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void paginatedBookingListingOnPostgresShouldBatchLoadSeatsWithoutNPlusOneAndSortStably() {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        List<Booking> toSave = new ArrayList<>();
        for (int i = 0; i < 6; i++) {
            Booking booking = Booking.builder()
                    .bookingReference("SCR-PG-LIST-" + i + "-" + UUID.randomUUID().toString().substring(0, 4).toUpperCase())
                    .userId(userId)
                    .userEmail("pg-list@screenly.dev")
                    .showId(showId)
                    .eventId(UUID.randomUUID())
                    .eventTitle("PG Paginated Event")
                    .venueName("PG IMAX")
                    .screenName("Audi 1")
                    .showStartTime(Instant.now().plus(2 + i, ChronoUnit.HOURS))
                    .totalAmount(new BigDecimal(200 + i * 50).setScale(2))
                    .currency("INR")
                    .status(BookingStatus.CONFIRMED)
                    .reservationMode(ReservationMode.SYNC_HTTP)
                    .expiresAt(Instant.now().plusSeconds(300))
                    .build();
            booking.addSeat(BookingSeat.builder().seatNumber("B2").seatTier("VIP").price(new BigDecimal("100.00")).build());
            booking.addSeat(BookingSeat.builder().seatNumber("A1").seatTier("REGULAR").price(new BigDecimal("100.00")).build());
            toSave.add(booking);
        }
        bookingRepository.saveAllAndFlush(toSave);

        Statistics stats = entityManagerFactory.unwrap(SessionFactory.class).getStatistics();
        stats.setStatisticsEnabled(true);

        // Empty page triggers <= 1 SQL statement (no seat query)
        stats.clear();
        PageResponse<BookingResponse> emptyPgPage = bookingService.listUserBookings(UUID.randomUUID(), 0, 20);
        assertThat(emptyPgPage.content()).isEmpty();
        assertThat(stats.getPrepareStatementCount()).isLessThanOrEqualTo(1L);

        // Non-empty page on PostgreSQL 16 triggers <= 3 SQL statements (no N+1)
        stats.clear();
        PageResponse<BookingResponse> page0 = bookingService.listUserBookings(userId, 0, 4);
        assertThat(stats.getPrepareStatementCount()).isLessThanOrEqualTo(3L);
        PageResponse<BookingResponse> page1 = bookingService.listUserBookings(userId, 1, 4);

        assertThat(page0.totalElements()).isEqualTo(6);
        assertThat(page0.totalPages()).isEqualTo(2);
        assertThat(page0.last()).isFalse();
        assertThat(page0.content()).hasSize(4);
        assertThat(page1.last()).isTrue();
        assertThat(page1.content()).hasSize(2);

        Set<UUID> seen = new HashSet<>();
        page0.content().forEach(b -> {
            seen.add(b.id());
            assertThat(b.seats()).extracting(BookingSeatResponse::seatNumber).containsExactly("A1", "B2");
        });
        page1.content().forEach(b -> {
            seen.add(b.id());
            assertThat(b.seats()).extracting(BookingSeatResponse::seatNumber).containsExactly("A1", "B2");
        });
        assertThat(seen).hasSize(6);

        PageResponse<BookingResponse> ascByAmount = bookingService.listUserBookings(userId, 0, 6, "totalAmount", "asc");
        assertThat(ascByAmount.content())
                .extracting(BookingResponse::totalAmount)
                .isSorted();
    }

    @Test
    void postgresQuotaReleaseOnExpiredFailedConfirmedConcurrentMismatchAndHttp429ShouldWork() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        CatalogShowDto show = sampleShow(showId, screenId);

        when(catalogClient.getShow(eq(showId), any())).thenReturn(show);
        when(catalogClient.getScreenSeats(eq(screenId), any())).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", new BigDecimal("300.00")),
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A2", "A", 2, "REGULAR", new BigDecimal("300.00"))
        ));
        when(seatInventoryClient.reserveSeats(any(SeatReservationRequest.class), any(), any()))
                .thenAnswer(inv -> {
                    SeatReservationRequest req = inv.getArgument(0);
                    return new SeatReservationResponse(req.bookingId(), req.showId(), "RESERVED", req.seatNumbers(), Instant.now().plusSeconds(300));
                });
        when(seatInventoryClient.releaseSeatsWithOutcome(any(), any(), any(), any()))
                .thenReturn(SeatReleaseOutcome.RELEASED);

        // CONFIRMED bookings must NOT consume the active hold quota
        for (int i = 0; i < 2; i++) {
            bookingRepository.saveAndFlush(Booking.builder()
                    .bookingReference("SCR-CONF-QUOTA-" + i)
                    .userId(userId)
                    .userEmail("quota-http@screenly.dev")
                    .showId(showId)
                    .eventId(UUID.randomUUID())
                    .eventTitle("Confirmed Event")
                    .venueName("Arena")
                    .screenName("Audi 1")
                    .showStartTime(Instant.now().plus(2, ChronoUnit.HOURS))
                    .totalAmount(new BigDecimal("300.00"))
                    .currency("INR")
                    .status(BookingStatus.CONFIRMED)
                    .reservationMode(ReservationMode.SYNC_HTTP)
                    .expiresAt(Instant.now().plusSeconds(300))
                    .build());
        }

        // Fill 3/3 active quota via HTTP controller
        String postToken = assertionService.sign(userId, "USER", "quota-http@screenly.dev", "POST", "/api/bookings");
        for (int i = 0; i < 3; i++) {
            mockMvc.perform(post("/api/bookings")
                            .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                            .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                            .header(SecurityHeaders.HEADER_USER_EMAIL, "quota-http@screenly.dev")
                            .header(SecurityHeaders.HEADER_INTERNAL_AUTH, postToken)
                            .header("Idempotency-Key", "http-quota-" + i)
                            .header(SecurityHeaders.HEADER_CORRELATION_ID, "corr-http-" + i)
                            .contentType(MediaType.APPLICATION_JSON)
                            .content("{\"showId\":\"" + showId + "\",\"seatNumbers\":[\"A1\"]}"))
                    .andExpect(status().isCreated())
                    .andExpect(jsonPath("$.data.status").value("AWAITING_PAYMENT"));
        }

        // 4th request hits real PostgreSQL-backed 429 JSON error contract
        mockMvc.perform(post("/api/bookings")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "quota-http@screenly.dev")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, postToken)
                        .header("Idempotency-Key", "http-quota-exceeded")
                        .header(SecurityHeaders.HEADER_CORRELATION_ID, "corr-429")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"showId\":\"" + showId + "\",\"seatNumbers\":[\"A2\"]}"))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.status").value(429))
                .andExpect(jsonPath("$.errorCode").value("ACTIVE_BOOKING_LIMIT_EXCEEDED"))
                .andExpect(jsonPath("$.path").value("/api/bookings"))
                .andExpect(jsonPath("$.timestamp").exists())
                .andExpect(jsonPath("$.traceId").value("corr-429"));

        // Payload mismatch with existing key at 3/3 quota still returns 409 IDEMPOTENCY_KEY_REUSED (not 429)
        mockMvc.perform(post("/api/bookings")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "quota-http@screenly.dev")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, postToken)
                        .header("Idempotency-Key", "http-quota-0")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"showId\":\"" + showId + "\",\"seatNumbers\":[\"A2\"]}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("IDEMPOTENCY_KEY_REUSED"));

        // EXPIRED transition frees quota
        Booking toExpire = bookingRepository.findWithSeatsByUserIdAndIdempotencyKey(userId, "http-quota-0").orElseThrow();
        assertThat(transactionService.expireIfEligible(toExpire.getId(), "corr-expire-quota")).isTrue();
        assertThat(bookingRepository.countByUserIdAndStatusIn(
                userId, List.of(BookingStatus.PENDING_SEAT_LOCK, BookingStatus.AWAITING_PAYMENT)))
                .isEqualTo(2L);

        // Failed sync 409 booking -> FAILED frees/does not consume quota
        when(seatInventoryClient.reserveSeats(any(SeatReservationRequest.class), any(), any()))
                .thenThrow(new ConflictException("SEATS_UNAVAILABLE", "Taken"))
                .thenAnswer(inv -> {
                    SeatReservationRequest req = inv.getArgument(0);
                    return new SeatReservationResponse(req.bookingId(), req.showId(), "RESERVED", req.seatNumbers(), Instant.now().plusSeconds(300));
                });

        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "quota-http@screenly.dev", "http-quota-failed", "corr-fail"))
                .isInstanceOf(ConflictException.class);
        assertThat(bookingRepository.findWithSeatsByUserIdAndIdempotencyKey(userId, "http-quota-failed")
                .orElseThrow().getStatus()).isEqualTo(BookingStatus.FAILED);

        // Concurrent threads sharing same key with DIFFERENT payloads: 1 wins, 2 get IDEMPOTENCY_KEY_REUSED (total active = 3)
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try {
            CountDownLatch ready = new CountDownLatch(3);
            CountDownLatch start = new CountDownLatch(1);
            List<List<String>> seatPayloads = List.of(List.of("A1"), List.of("A2"), List.of("A1", "A2"));
            List<Future<Object>> raceFutures = new ArrayList<>();
            for (List<String> payloadSeats : seatPayloads) {
                raceFutures.add(executor.submit(() -> {
                    ready.countDown();
                    assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                    try {
                        return bookingService.createBooking(
                                new CreateBookingRequest(showId, payloadSeats),
                                userId,
                                "quota-http@screenly.dev",
                                "http-quota-same-key-mismatch",
                                "corr-mismatch-race"
                        ).booking();
                    } catch (ConflictException ex) {
                        return ex;
                    }
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            int createdCount = 0;
            int conflictCount = 0;
            for (Future<Object> f : raceFutures) {
                Object out = f.get(15, TimeUnit.SECONDS);
                if (out instanceof BookingResponse) {
                    createdCount++;
                } else {
                    assertThat(((ConflictException) out).getErrorCode()).isEqualTo("IDEMPOTENCY_KEY_REUSED");
                    conflictCount++;
                }
            }
            assertThat(createdCount).isEqualTo(1);
            assertThat(conflictCount).isEqualTo(2);
            assertThat(bookingRepository.countByUserIdAndStatusIn(
                    userId, List.of(BookingStatus.PENDING_SEAT_LOCK, BookingStatus.AWAITING_PAYMENT)))
                    .isEqualTo(3L);
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void kafkaSeatsReservationFailedDltAndConfirmedProtectionShouldWork() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        // 1. ASYNC_EVENT booking transitions to FAILED on live Kafka SeatsReservationFailedEvent
        BookingResponse pending = transactionService.createPendingBooking(
                "SCR-KAFKA-FAIL-1", userId, "kafka-fail@screenly.dev", null, null,
                sampleShow(showId, UUID.randomUUID()),
                List.of(BookingSeat.builder().seatNumber("H1").seatTier("REGULAR").price(new BigDecimal("300.00")).build()),
                new BigDecimal("300.00"), Instant.now().plusSeconds(300), true, "corr-kfail"
        );
        EventEnvelope<SeatsReservationFailedEvent> failedEnv = EventEnvelope.create(
                "SeatsReservationFailedEvent", "corr-kfail", "seat-inventory-service",
                new SeatsReservationFailedEvent(pending.id(), pending.bookingReference(), userId, List.of("H1"), List.of("H1"), "Already locked")
        );
        kafkaTemplate.send(KafkaTopics.SEATS_RESERVATION_FAILED, pending.id().toString(), objectMapper.writeValueAsString(failedEnv)).get();
        awaitCondition(() -> bookingRepository.findById(pending.id()).orElseThrow().getStatus() == BookingStatus.FAILED,
                Duration.ofSeconds(15));
        assertThat(processedEventRepository.existsByEventId(failedEnv.eventId())).isTrue();

        // 2. Malformed JSON on SEATS_RESERVATION_FAILED routes cleanly to .DLT
        String badFailedPayload = "{malformed-reservation-failed";
        kafkaTemplate.send(KafkaTopics.SEATS_RESERVATION_FAILED, "bad-fail-key", badFailedPayload).get();
        List<String> failedDlt = pollTopic(KafkaTopics.SEATS_RESERVATION_FAILED + KafkaTopics.DLT_SUFFIX, 1);
        assertThat(failedDlt).containsExactly(badFailedPayload);

        // 3. Late SeatsExpiredEvent & SeatsReservationFailedEvent leave CONFIRMED booking intact
        Booking confirmed = saveBooking("SCR-KAFKA-CONF-1", BookingStatus.CONFIRMED, ReservationMode.ASYNC_EVENT, Instant.now().minusSeconds(30));
        EventEnvelope<SeatsExpiredEvent> lateExp = EventEnvelope.create(
                "SeatsExpiredEvent", "corr-kconf-exp", "seat-inventory-service",
                new SeatsExpiredEvent(confirmed.getId(), confirmed.getShowId(), List.of("H2"), Instant.now())
        );
        EventEnvelope<SeatsReservationFailedEvent> lateFail = EventEnvelope.create(
                "SeatsReservationFailedEvent", "corr-kconf-fail", "seat-inventory-service",
                new SeatsReservationFailedEvent(confirmed.getId(), confirmed.getBookingReference(), confirmed.getUserId(), List.of("H2"), List.of("H2"), "Late failure")
        );
        kafkaTemplate.send(KafkaTopics.SEATS_EXPIRED, confirmed.getId().toString(), objectMapper.writeValueAsString(lateExp)).get();
        kafkaTemplate.send(KafkaTopics.SEATS_RESERVATION_FAILED, confirmed.getId().toString(), objectMapper.writeValueAsString(lateFail)).get();

        awaitCondition(() -> processedEventRepository.existsByEventId(lateExp.eventId())
                && processedEventRepository.existsByEventId(lateFail.eventId()), Duration.ofSeconds(15));
        assertThat(bookingRepository.findById(confirmed.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.CONFIRMED);
    }

    @Test
    void paymentSuccessConfirmsOnlyWhenInventoryConfirmsAndPaymentFailureReleases() throws Exception {
        Booking awaitingConfirm = saveBooking(
                "SCR-20261216-PAY1",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        when(seatInventoryClient.confirmSeats(
                eq(awaitingConfirm.getId()), eq("TXN-OK-1"), eq("confirm-" + awaitingConfirm.getId()), anyString()))
                .thenReturn(new SeatReservationResponse(
                        awaitingConfirm.getId(), awaitingConfirm.getShowId(), "CONFIRMED", List.of("A1"), Instant.now().plusSeconds(300)));

        UUID payOkEventId = UUID.randomUUID();
        kafkaTemplate.send(KafkaTopics.PAYMENT_SUCCESS, awaitingConfirm.getId().toString(),
                objectMapper.writeValueAsString(new EventEnvelope<>(
                        payOkEventId, "PaymentSuccessEvent", "corr-pay-ok", Instant.now(), "payment-service",
                        new PaymentSuccessEvent(UUID.randomUUID(), awaitingConfirm.getId(), awaitingConfirm.getBookingReference(),
                                awaitingConfirm.getUserId(), awaitingConfirm.getUserEmail(), awaitingConfirm.getTotalAmount(),
                                "INR", "TXN-OK-1", Instant.now())
                ))).get(10, TimeUnit.SECONDS);

        awaitCondition(() -> bookingRepository.findById(awaitingConfirm.getId()).orElseThrow().getStatus() == BookingStatus.CONFIRMED,
                Duration.ofSeconds(15));
        assertThat(processedEventRepository.existsByEventId(payOkEventId)).isTrue();
        assertThat(outboxFor(awaitingConfirm.getId()))
                .anyMatch(e -> "BookingConfirmedEvent".equals(e.getEventType()));

        // PaymentSuccessEvent when Inventory rejects with RESERVATION_EXPIRED -> EXPIRED + PAYMENT_RECONCILE refund audit
        Booking expiredInventoryBooking = saveBooking(
                "SCR-20261216-PAY2",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        when(seatInventoryClient.confirmSeats(
                eq(expiredInventoryBooking.getId()), eq("TXN-EXP-1"), eq("confirm-" + expiredInventoryBooking.getId()), anyString()))
                .thenThrow(new ConflictException("RESERVATION_EXPIRED", "Reservation expired in Inventory"));

        UUID payExpiredEventId = UUID.randomUUID();
        kafkaTemplate.send(KafkaTopics.PAYMENT_SUCCESS, expiredInventoryBooking.getId().toString(),
                objectMapper.writeValueAsString(new EventEnvelope<>(
                        payExpiredEventId, "PaymentSuccessEvent", "corr-pay-exp", Instant.now(), "payment-service",
                        new PaymentSuccessEvent(UUID.randomUUID(), expiredInventoryBooking.getId(), expiredInventoryBooking.getBookingReference(),
                                expiredInventoryBooking.getUserId(), expiredInventoryBooking.getUserEmail(),
                                expiredInventoryBooking.getTotalAmount(), "INR", "TXN-EXP-1", Instant.now())
                ))).get(10, TimeUnit.SECONDS);

        awaitCondition(() -> bookingRepository.findById(expiredInventoryBooking.getId()).orElseThrow().getStatus() == BookingStatus.EXPIRED,
                Duration.ofSeconds(15));
        assertThat(outboxFor(expiredInventoryBooking.getId()))
                .anyMatch(e -> "BookingExpiredEvent".equals(e.getEventType()));
        assertThat(outboxFor(expiredInventoryBooking.getId()))
                .noneMatch(e -> "BookingConfirmedEvent".equals(e.getEventType()));
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(expiredInventoryBooking.getId(), RecoveryTaskType.PAYMENT_RECONCILE))
                .isPresent();

        // PaymentSuccessEvent when Inventory rejects with RESERVATION_RELEASED -> FAILED + BookingCancelledEvent (not EXPIRED)
        Booking releasedInventoryBooking = saveBooking(
                "SCR-20261216-PAY2B",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        when(seatInventoryClient.confirmSeats(
                eq(releasedInventoryBooking.getId()), eq("TXN-REL-1"), eq("confirm-" + releasedInventoryBooking.getId()), anyString()))
                .thenThrow(new ConflictException("RESERVATION_RELEASED", "Seats were already released"));

        kafkaTemplate.send(KafkaTopics.PAYMENT_SUCCESS, releasedInventoryBooking.getId().toString(),
                objectMapper.writeValueAsString(new EventEnvelope<>(
                        UUID.randomUUID(), "PaymentSuccessEvent", "corr-pay-rel", Instant.now(), "payment-service",
                        new PaymentSuccessEvent(UUID.randomUUID(), releasedInventoryBooking.getId(), releasedInventoryBooking.getBookingReference(),
                                releasedInventoryBooking.getUserId(), releasedInventoryBooking.getUserEmail(),
                                releasedInventoryBooking.getTotalAmount(), "INR", "TXN-REL-1", Instant.now())
                ))).get(10, TimeUnit.SECONDS);

        awaitCondition(() -> bookingRepository.findById(releasedInventoryBooking.getId()).orElseThrow().getStatus() == BookingStatus.FAILED,
                Duration.ofSeconds(15));
        assertThat(outboxFor(releasedInventoryBooking.getId()))
                .anyMatch(e -> "BookingCancelledEvent".equals(e.getEventType()));
        assertThat(outboxFor(releasedInventoryBooking.getId()))
                .noneMatch(e -> "BookingExpiredEvent".equals(e.getEventType()));

        // PaymentFailedEvent cancels booking and executes immediate release
        Booking payFailBooking = saveBooking(
                "SCR-20261216-PAY3",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(payFailBooking.getId()), anyString(), anyString(), anyString()))
                .thenReturn(SeatReleaseOutcome.RELEASED);

        UUID payFailEventId = UUID.randomUUID();
        kafkaTemplate.send(KafkaTopics.PAYMENT_FAILED, payFailBooking.getId().toString(),
                objectMapper.writeValueAsString(new EventEnvelope<>(
                        payFailEventId, "PaymentFailedEvent", "corr-pay-fail", Instant.now(), "payment-service",
                        new PaymentFailedEvent(UUID.randomUUID(), payFailBooking.getId(), payFailBooking.getBookingReference(),
                                payFailBooking.getUserId(), payFailBooking.getUserEmail(), payFailBooking.getTotalAmount(),
                                "INR", "Card declined", Instant.now())
                ))).get(10, TimeUnit.SECONDS);

        awaitCondition(() -> bookingRepository.findById(payFailBooking.getId()).orElseThrow().getStatus() == BookingStatus.CANCELLED,
                Duration.ofSeconds(15));
        verify(seatInventoryClient).releaseSeatsWithOutcome(eq(payFailBooking.getId()), anyString(), anyString(), anyString());
    }

    @Test
    void paymentConfirmationRacesWithHttpCancelAndExpirationWithoutSplitBrain() throws Exception {
        // 1. Order A: Payment confirmation enters TX1 -> CONFIRMING_PAYMENT first; concurrent HTTP cancel & expiry MUST fail/skip
        Booking payFirst = saveBooking(
                "SCR-RACE-PAY-1",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().minusSeconds(30) // Also overdue to verify expiry skips CONFIRMING_PAYMENT
        );
        CountDownLatch enteredConfirmHttp = new CountDownLatch(1);
        CountDownLatch allowConfirmFinish = new CountDownLatch(1);

        when(seatInventoryClient.confirmSeats(
                eq(payFirst.getId()), eq("TXN-RACE-1"), eq("confirm-" + payFirst.getId()), anyString()))
                .thenAnswer(inv -> {
                    enteredConfirmHttp.countDown();
                    assertThat(allowConfirmFinish.await(15, TimeUnit.SECONDS)).isTrue();
                    return new SeatReservationResponse(
                            payFirst.getId(), payFirst.getShowId(), "CONFIRMED", List.of("A1"), Instant.now().plusSeconds(300));
                });

        EventEnvelope<PaymentSuccessEvent> payFirstEnv = new EventEnvelope<>(
                UUID.randomUUID(), "PaymentSuccessEvent", "corr-race-1", Instant.now(), "payment-service",
                new PaymentSuccessEvent(UUID.randomUUID(), payFirst.getId(), payFirst.getBookingReference(),
                        payFirst.getUserId(), payFirst.getUserEmail(), payFirst.getTotalAmount(),
                        "INR", "TXN-RACE-1", Instant.now())
        );

        ExecutorService pool = Executors.newSingleThreadExecutor();
        try {
            Future<?> consumerFuture = pool.submit(() -> {
                try {
                    sagaConsumer.onPaymentSuccess(objectMapper.writeValueAsString(payFirstEnv));
                } catch (Exception ex) {
                    throw new RuntimeException(ex);
                }
            });

            assertThat(enteredConfirmHttp.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(bookingRepository.findById(payFirst.getId()).orElseThrow().getStatus())
                    .isEqualTo(BookingStatus.CONFIRMING_PAYMENT);

            // HTTP cancel during Inventory confirmation MUST be rejected (409 Conflict), never creating CANCELLED split-brain
            assertThatThrownBy(() -> bookingService.cancelBooking(
                    payFirst.getId(), new CancelBookingRequest("Race cancel"), payFirst.getUserId(), false, "corr-cancel"))
                    .isInstanceOf(ConflictException.class)
                    .hasMessageContaining("Payment confirmation is currently in progress");

            // Expiration scheduler batch MUST skip CONFIRMING_PAYMENT even though expires_at < NOW
            assertThat(transactionService.expireOverdueBatch(50)).doesNotContain(payFirst.getId());

            allowConfirmFinish.countDown();
            consumerFuture.get(15, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }

        Booking confirmedPayFirst = bookingRepository.findById(payFirst.getId()).orElseThrow();
        assertThat(confirmedPayFirst.getStatus()).isEqualTo(BookingStatus.CONFIRMED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(payFirst.getId(), RecoveryTaskType.PAYMENT_CONFIRM))
                .get().extracting(BookingRecoveryTask::getStatus).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(outboxFor(payFirst.getId())).anyMatch(e -> "BookingConfirmedEvent".equals(e.getEventType()));

        // 2. Order B: HTTP cancel wins first -> late PaymentSuccessEvent MUST NOT confirm Inventory and MUST persist PAYMENT_RECONCILE
        Booking cancelFirst = saveBooking(
                "SCR-RACE-CAN-2",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(cancelFirst.getId()), anyString(), anyString(), anyString()))
                .thenReturn(SeatReleaseOutcome.RELEASED);
        when(seatInventoryClient.getReservationStatus(eq(cancelFirst.getId()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        cancelFirst.getId(), cancelFirst.getShowId(), InventoryReservationStatus.RELEASED, List.of("A1"), null));

        bookingService.cancelBooking(
                cancelFirst.getId(), new CancelBookingRequest("Cancelled first"), cancelFirst.getUserId(), false, "corr-c2");

        UUID lateCancelPayId = UUID.randomUUID();
        sagaConsumer.onPaymentSuccess(objectMapper.writeValueAsString(new EventEnvelope<>(
                lateCancelPayId, "PaymentSuccessEvent", "corr-late-pay-1", Instant.now(), "payment-service",
                new PaymentSuccessEvent(UUID.randomUUID(), cancelFirst.getId(), cancelFirst.getBookingReference(),
                        cancelFirst.getUserId(), cancelFirst.getUserEmail(), cancelFirst.getTotalAmount(),
                        "INR", "TXN-LATE-C", Instant.now())
        )));

        assertThat(bookingRepository.findById(cancelFirst.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.CANCELLED);
        verify(seatInventoryClient, never())
                .confirmSeats(eq(cancelFirst.getId()), anyString(), anyString(), anyString());
        BookingRecoveryTask reconcileCancel = recoveryTaskRepository
                .findByBookingIdAndTaskType(cancelFirst.getId(), RecoveryTaskType.PAYMENT_RECONCILE)
                .orElseThrow();
        assertThat(reconcileCancel.getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(reconcileCancel.getLastError()).contains("TXN-LATE-C");

        // 3. Order C: Expiration scheduler wins first -> late PaymentSuccessEvent MUST NOT confirm Inventory and MUST persist PAYMENT_RECONCILE
        Booking expireFirst = saveBooking(
                "SCR-RACE-EXP-3",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().minusSeconds(60)
        );
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(expireFirst.getId()), anyString(), anyString(), anyString()))
                .thenReturn(SeatReleaseOutcome.RELEASED);
        when(seatInventoryClient.getReservationStatus(eq(expireFirst.getId()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        expireFirst.getId(), expireFirst.getShowId(), InventoryReservationStatus.EXPIRED, List.of("A1"), null));

        assertThat(transactionService.expireOverdueBatch(50)).contains(expireFirst.getId());
        sagaConsumer.onPaymentSuccess(objectMapper.writeValueAsString(new EventEnvelope<>(
                UUID.randomUUID(), "PaymentSuccessEvent", "corr-late-exp-1", Instant.now(), "payment-service",
                new PaymentSuccessEvent(UUID.randomUUID(), expireFirst.getId(), expireFirst.getBookingReference(),
                        expireFirst.getUserId(), expireFirst.getUserEmail(), expireFirst.getTotalAmount(),
                        "INR", "TXN-LATE-E", Instant.now())
        )));

        assertThat(bookingRepository.findById(expireFirst.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.EXPIRED);
        verify(seatInventoryClient, never())
                .confirmSeats(eq(expireFirst.getId()), anyString(), anyString(), anyString());
        BookingRecoveryTask reconcileExp = recoveryTaskRepository
                .findByBookingIdAndTaskType(expireFirst.getId(), RecoveryTaskType.PAYMENT_RECONCILE)
                .orElseThrow();
        assertThat(reconcileExp.getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(reconcileExp.getLastError()).contains("TXN-LATE-E");
    }

    @Test
    void paymentConfirmationRecoversAfterDbFailureAndDltAndDeduplicatesReplay() throws Exception {
        Booking booking = saveBooking(
                "SCR-PAY-DLT-REC",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );

        AtomicInteger confirmCalls = new AtomicInteger(0);
        when(seatInventoryClient.confirmSeats(
                eq(booking.getId()), eq("TXN-DLT-REC"), eq("confirm-" + booking.getId()), anyString()))
                .thenAnswer(inv -> {
                    confirmCalls.incrementAndGet();
                    return new SeatReservationResponse(
                            booking.getId(), booking.getShowId(), "CONFIRMED", List.of("B1"), Instant.now().plusSeconds(300));
                });

        // Inject PostgreSQL trigger failing ONLY the final TX2 UPDATE bookings SET status = 'CONFIRMED'
        jdbcTemplate.execute("""
                CREATE OR REPLACE FUNCTION fail_booking_confirm_update() RETURNS TRIGGER AS $$
                BEGIN
                    IF NEW.id = '%s'::uuid AND NEW.status = 'CONFIRMED' THEN
                        RAISE EXCEPTION 'Simulated Booking DB outage after Inventory confirm';
                    END IF;
                    RETURN NEW;
                END;
                $$ LANGUAGE plpgsql
                """.formatted(booking.getId()));
        jdbcTemplate.execute("""
                CREATE TRIGGER trg_fail_booking_confirm_update
                BEFORE UPDATE ON bookings
                FOR EACH ROW EXECUTE FUNCTION fail_booking_confirm_update()
                """);

        UUID payEventId = UUID.randomUUID();
        String rawEvent = objectMapper.writeValueAsString(new EventEnvelope<>(
                payEventId, "PaymentSuccessEvent", "corr-dlt-rec", Instant.now(), "payment-service",
                new PaymentSuccessEvent(UUID.randomUUID(), booking.getId(), booking.getBookingReference(),
                        booking.getUserId(), booking.getUserEmail(), booking.getTotalAmount(),
                        "INR", "TXN-DLT-REC", Instant.now())
        ));

        try {
            // Exhaust Kafka retries until the message lands in screenly.payment.success.DLT while Inventory already confirmed
            kafkaTemplate.send(KafkaTopics.PAYMENT_SUCCESS, booking.getId().toString(), rawEvent).get(10, TimeUnit.SECONDS);

            List<String> dltRecords = pollTopic(KafkaTopics.PAYMENT_SUCCESS + KafkaTopics.DLT_SUFFIX, 1);
            assertThat(dltRecords).containsExactly(rawEvent);
        } finally {
            jdbcTemplate.execute("DROP TRIGGER IF EXISTS trg_fail_booking_confirm_update ON bookings");
            jdbcTemplate.execute("DROP FUNCTION IF EXISTS fail_booking_confirm_update()");
        }

        // Booking MUST be safely parked in CONFIRMING_PAYMENT (never dropped back to EXPIRED or CANCELLED)
        assertThat(bookingRepository.findById(booking.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.CONFIRMING_PAYMENT);
        assertThat(processedEventRepository.existsByEventId(payEventId)).isFalse();
        assertThat(confirmCalls.get()).isGreaterThanOrEqualTo(1);

        // Make durable PAYMENT_CONFIRM task immediately due and execute recovery scheduler cleanly (post-DB-outage)
        jdbcTemplate.update("UPDATE booking_recovery_tasks SET next_attempt_at = NOW() - INTERVAL '10 seconds' WHERE booking_id = ?",
                booking.getId());
        BookingRecoveryScheduler manualScheduler =
                new BookingRecoveryScheduler(transactionService, seatReleaseExecutor, paymentConfirmationExecutor);
        manualScheduler.processDueRecoveryTasks();

        Booking recovered = bookingRepository.findById(booking.getId()).orElseThrow();
        assertThat(recovered.getStatus()).isEqualTo(BookingStatus.CONFIRMED);
        assertThat(processedEventRepository.existsByEventId(payEventId)).isTrue();
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(booking.getId(), RecoveryTaskType.PAYMENT_CONFIRM))
                .get().extracting(BookingRecoveryTask::getStatus).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(outboxFor(booking.getId())).filteredOn(e -> "BookingConfirmedEvent".equals(e.getEventType())).hasSize(1);

        // Replay exact same PaymentSuccessEvent (as if replayed from .DLT after autonomous recovery)
        int callsBeforeReplay = confirmCalls.get();
        kafkaTemplate.send(KafkaTopics.PAYMENT_SUCCESS, booking.getId().toString(), rawEvent).get(10, TimeUnit.SECONDS);
        sagaConsumer.onPaymentSuccess(rawEvent);

        assertThat(confirmCalls.get()).isEqualTo(callsBeforeReplay);
        assertThat(outboxFor(booking.getId())).filteredOn(e -> "BookingConfirmedEvent".equals(e.getEventType())).hasSize(1);
    }

    @Test
    void shouldConvergeBookingPaymentMismatchesConfirmExhaustionAndRefundTasks() {
        // 1. AWAITING_PAYMENT -> FAILED always emits BookingCancelledEvent and schedules SEAT_RELEASE
        Booking awaitingFail = saveBooking(
                "SCR-20261224-AWF1",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        transactionService.markReservationFailed(awaitingFail.getId(), "Reservation lost", false, "corr-awf");
        assertThat(bookingRepository.findById(awaitingFail.getId()).orElseThrow().getStatus()).isEqualTo(BookingStatus.FAILED);
        assertThat(outboxFor(awaitingFail.getId())).anyMatch(e -> "BookingCancelledEvent".equals(e.getEventType()));
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(awaitingFail.getId(), RecoveryTaskType.SEAT_RELEASE)).isPresent();

        // 2. PaymentSuccessEvent colliding with already-FAILED booking queues durable PAYMENT_REFUND when Inventory is RELEASED
        Booking failedMismatch = saveBooking(
                "SCR-20261224-FM01",
                BookingStatus.FAILED,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        when(seatInventoryClient.getReservationStatus(eq(failedMismatch.getId()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        failedMismatch.getId(), failedMismatch.getShowId(), InventoryReservationStatus.RELEASED, List.of("A1"), null));
        BookingTransactionService.PaymentConfirmBeginResult mismatchBegin = transactionService.beginPaymentConfirmation(
                UUID.randomUUID(), "PaymentSuccessEvent",
                new PaymentSuccessEvent(UUID.randomUUID(), failedMismatch.getId(), failedMismatch.getBookingReference(),
                        failedMismatch.getUserId(), failedMismatch.getUserEmail(), failedMismatch.getTotalAmount(),
                        "INR", "TXN-FM-1", Instant.now()),
                120000L
        );
        assertThat(mismatchBegin.action()).isEqualTo(BookingTransactionService.PaymentConfirmBeginAction.MISMATCH_RECONCILE);
        paymentConfirmationExecutor.executeClaimedReconciliation(mismatchBegin.task(), "corr-fm-1");
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(failedMismatch.getId(), RecoveryTaskType.PAYMENT_REFUND))
                .get().extracting(BookingRecoveryTask::getStatus).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        verify(paymentClient).triggerRefund(eq(failedMismatch.getId()), anyString(), eq("corr-fm-1"));

        // 3. SPLIT_BRAIN (Inventory CONFIRMED while booking is CANCELLED) keeps PAYMENT_RECONCILE FAILED and does NOT refund
        Booking splitBrain = saveBooking(
                "SCR-20261224-SB01",
                BookingStatus.CANCELLED,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        when(seatInventoryClient.getReservationStatus(eq(splitBrain.getId()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        splitBrain.getId(), splitBrain.getShowId(), InventoryReservationStatus.CONFIRMED, List.of("A1"), null));
        BookingTransactionService.PaymentConfirmBeginResult sbBegin = transactionService.beginPaymentConfirmation(
                UUID.randomUUID(), "PaymentSuccessEvent",
                new PaymentSuccessEvent(UUID.randomUUID(), splitBrain.getId(), splitBrain.getBookingReference(),
                        splitBrain.getUserId(), splitBrain.getUserEmail(), splitBrain.getTotalAmount(),
                        "INR", "TXN-SB-1", Instant.now()),
                120000L
        );
        paymentConfirmationExecutor.executeClaimedReconciliation(sbBegin.task(), "corr-sb-1");
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(splitBrain.getId(), RecoveryTaskType.PAYMENT_RECONCILE))
                .get().extracting(BookingRecoveryTask::getStatus).isEqualTo(RecoveryTaskStatus.FAILED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(splitBrain.getId(), RecoveryTaskType.PAYMENT_REFUND))
                .isEmpty();

        // 4. PAYMENT_CONFIRM exhaustion schedules PAYMENT_RECONCILE which self-heals CONFIRMING_PAYMENT -> CONFIRMED
        Booking stuckConfirm = saveBooking(
                "SCR-20261224-SC01",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        BookingTransactionService.PaymentConfirmBeginResult scBegin = transactionService.beginPaymentConfirmation(
                UUID.randomUUID(), "PaymentSuccessEvent",
                new PaymentSuccessEvent(UUID.randomUUID(), stuckConfirm.getId(), stuckConfirm.getBookingReference(),
                        stuckConfirm.getUserId(), stuckConfirm.getUserEmail(), stuckConfirm.getTotalAmount(),
                        "INR", "TXN-SC-1", Instant.now()),
                120000L
        );
        transactionService.schedulePaymentReconcileAfterConfirmExhausted(scBegin.task(), "Inventory timeout");
        when(seatInventoryClient.getReservationStatus(eq(stuckConfirm.getId()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        stuckConfirm.getId(), stuckConfirm.getShowId(), InventoryReservationStatus.CONFIRMED, List.of("A1"), null));
        BookingTransactionService.RecoveryClaimBatch recBatch =
                transactionService.claimDuePaymentTasks(RecoveryTaskType.PAYMENT_RECONCILE, 10, 120000L);
        BookingTransactionService.ClaimedRecoveryTask recTask = recBatch.tasks().stream()
                .filter(t -> stuckConfirm.getId().equals(t.bookingId())).findFirst().orElseThrow();
        paymentConfirmationExecutor.executeClaimedReconciliation(recTask, "corr-sc-1");
        assertThat(bookingRepository.findById(stuckConfirm.getId()).orElseThrow().getStatus()).isEqualTo(BookingStatus.CONFIRMED);
        assertThat(outboxFor(stuckConfirm.getId())).anyMatch(e -> "BookingConfirmedEvent".equals(e.getEventType()));

        // 5. CONFIRMING_PAYMENT reconciled against EXPIRED Inventory -> EXPIRED + BookingExpiredEvent + PAYMENT_REFUND
        Booking stuckExpired = saveBooking(
                "SCR-20261224-SE01",
                BookingStatus.AWAITING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        BookingTransactionService.PaymentConfirmBeginResult seBegin = transactionService.beginPaymentConfirmation(
                UUID.randomUUID(), "PaymentSuccessEvent",
                new PaymentSuccessEvent(UUID.randomUUID(), stuckExpired.getId(), stuckExpired.getBookingReference(),
                        stuckExpired.getUserId(), stuckExpired.getUserEmail(), stuckExpired.getTotalAmount(),
                        "INR", "TXN-SE-1", Instant.now()),
                120000L
        );
        transactionService.schedulePaymentReconcileAfterConfirmExhausted(seBegin.task(), "Inventory timeout");
        when(seatInventoryClient.getReservationStatus(eq(stuckExpired.getId()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        stuckExpired.getId(), stuckExpired.getShowId(), InventoryReservationStatus.EXPIRED, List.of("A1"), null));
        BookingTransactionService.RecoveryClaimBatch seBatch =
                transactionService.claimDuePaymentTasks(RecoveryTaskType.PAYMENT_RECONCILE, 10, 120000L);
        BookingTransactionService.ClaimedRecoveryTask seTask = seBatch.tasks().stream()
                .filter(t -> stuckExpired.getId().equals(t.bookingId())).findFirst().orElseThrow();
        paymentConfirmationExecutor.executeClaimedReconciliation(seTask, "corr-se-1");
        assertThat(bookingRepository.findById(stuckExpired.getId()).orElseThrow().getStatus()).isEqualTo(BookingStatus.EXPIRED);
        assertThat(outboxFor(stuckExpired.getId())).anyMatch(e -> "BookingExpiredEvent".equals(e.getEventType()));
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(stuckExpired.getId(), RecoveryTaskType.PAYMENT_REFUND))
                .get().extracting(BookingRecoveryTask::getStatus).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        verify(paymentClient).triggerRefund(eq(stuckExpired.getId()), anyString(), eq("corr-se-1"));
    }

    @Test
    void shouldNotStarveLeaseExpiredPaymentConfirmBehindOlderFailedTasks() {
        Instant base = Instant.now().minus(2, ChronoUnit.HOURS).truncatedTo(ChronoUnit.MILLIS);

        // Seed 60 older FAILED tasks across other task types (exceeding page size 50)
        for (int i = 0; i < 60; i++) {
            Booking other = saveBooking(
                    "SCR-20261225-F" + String.format("%03d", i),
                    BookingStatus.CANCELLED,
                    ReservationMode.SYNC_HTTP,
                    Instant.now().plusSeconds(300)
            );
            RecoveryTaskType otherType = switch (i % 3) {
                case 0 -> RecoveryTaskType.SEAT_RELEASE;
                case 1 -> RecoveryTaskType.STALE_LOCK_RECONCILE;
                default -> RecoveryTaskType.PAYMENT_RECONCILE;
            };
            recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                    .bookingId(other.getId())
                    .taskType(otherType)
                    .idempotencyKey("old-fail-" + otherType.name().toLowerCase() + "-" + other.getId())
                    .reason("Historical failure #" + i)
                    .status(RecoveryTaskStatus.FAILED)
                    .retryCount(6)
                    .maxRetries(6)
                    .nextAttemptAt(base.plusSeconds(i))
                    .lastAttemptAt(base.plusSeconds(i))
                    .build());
        }

        // First lease-expired PAYMENT_CONFIRM task (newer nextAttemptAt than all 60 older FAILED tasks)
        Booking starved1 = saveBooking(
                "SCR-20261225-PC01",
                BookingStatus.CONFIRMING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        UUID event1 = UUID.randomUUID();
        recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(starved1.getId())
                .taskType(RecoveryTaskType.PAYMENT_CONFIRM)
                .idempotencyKey("pay-confirm-" + starved1.getId())
                .reason("Confirm payment")
                .status(RecoveryTaskStatus.PROCESSING)
                .retryCount(5)
                .maxRetries(6)
                .nextAttemptAt(Instant.now().minusSeconds(60))
                .lockedUntil(Instant.now().minusSeconds(5))
                .sourceEventId(event1)
                .sourceEventType("PaymentSuccessEvent")
                .transactionReference("TXN-STARVED-1")
                .build());

        BookingTransactionService.RecoveryClaimBatch batch1 =
                transactionService.claimDuePaymentTasks(RecoveryTaskType.PAYMENT_CONFIRM, 15, 120000L);
        assertThat(batch1.expiredLeaseFailures()).isEqualTo(1);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(starved1.getId(), RecoveryTaskType.PAYMENT_CONFIRM))
                .get().extracting(BookingRecoveryTask::getStatus).isEqualTo(RecoveryTaskStatus.FAILED);
        BookingRecoveryTask reconcile1 = recoveryTaskRepository
                .findByBookingIdAndTaskType(starved1.getId(), RecoveryTaskType.PAYMENT_RECONCILE)
                .orElseThrow();
        assertThat(reconcile1.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(reconcile1.getSourceEventId()).isEqualTo(event1);
        assertThat(reconcile1.getTransactionReference()).isEqualTo("TXN-STARVED-1");

        // Trigger a second lease-expired PAYMENT_CONFIRM task and re-run claiming to verify idempotency (no duplicates)
        Booking starved2 = saveBooking(
                "SCR-20261225-PC02",
                BookingStatus.CONFIRMING_PAYMENT,
                ReservationMode.SYNC_HTTP,
                Instant.now().plusSeconds(300)
        );
        recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(starved2.getId())
                .taskType(RecoveryTaskType.PAYMENT_CONFIRM)
                .idempotencyKey("pay-confirm-" + starved2.getId())
                .reason("Confirm payment 2")
                .status(RecoveryTaskStatus.PROCESSING)
                .retryCount(5)
                .maxRetries(6)
                .nextAttemptAt(Instant.now().minusSeconds(30))
                .lockedUntil(Instant.now().minusSeconds(5))
                .sourceEventId(UUID.randomUUID())
                .sourceEventType("PaymentSuccessEvent")
                .transactionReference("TXN-STARVED-2")
                .build());

        BookingTransactionService.RecoveryClaimBatch batch2 =
                transactionService.claimDuePaymentTasks(RecoveryTaskType.PAYMENT_CONFIRM, 15, 120000L);
        assertThat(batch2.expiredLeaseFailures()).isEqualTo(1);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(starved2.getId(), RecoveryTaskType.PAYMENT_RECONCILE))
                .get().extracting(BookingRecoveryTask::getStatus).isEqualTo(RecoveryTaskStatus.PENDING);

        // Repeat scheduler invocation; starved1 must still have exactly one PAYMENT_RECONCILE row
        transactionService.claimDuePaymentTasks(RecoveryTaskType.PAYMENT_CONFIRM, 15, 120000L);
        long starved1ReconcileCount = recoveryTaskRepository.findAll().stream()
                .filter(t -> starved1.getId().equals(t.getBookingId())
                        && t.getTaskType() == RecoveryTaskType.PAYMENT_RECONCILE)
                .count();
        assertThat(starved1ReconcileCount).isEqualTo(1L);
    }

    private BookingRecoveryTask createDueReconcileTask(UUID bookingId, Instant nextAttemptAt) {
        return recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(bookingId)
                .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                .idempotencyKey("reconcile-" + bookingId)
                .status(RecoveryTaskStatus.PENDING)
                .nextAttemptAt(nextAttemptAt)
                .build());
    }

    private Booking saveBooking(String ref, BookingStatus status, ReservationMode mode, Instant expiresAt) {
        return bookingRepository.saveAndFlush(Booking.builder()
                .bookingReference(ref)
                .userId(UUID.randomUUID())
                .userEmail("pg@screenly.dev")
                .showId(UUID.randomUUID())
                .eventId(UUID.randomUUID())
                .eventTitle("Postgres Show")
                .venueName("Arena")
                .screenName("Audi 1")
                .showStartTime(Instant.now().plus(3, ChronoUnit.HOURS))
                .totalAmount(new BigDecimal("350.00"))
                .currency("INR")
                .status(status)
                .reservationMode(mode)
                .expiresAt(expiresAt)
                .build());
    }

    private CatalogShowDto sampleShow(UUID showId, UUID screenId) {
        return new CatalogShowDto(
                showId, UUID.randomUUID(), "Horizon of Stars", "MOVIE",
                UUID.randomUUID(), "Grand IMAX", "Indiranagar", "Bengaluru",
                screenId, "Audi 1", LocalDate.now().plusDays(1),
                Instant.now().plus(3, ChronoUnit.HOURS), Instant.now().plus(5, ChronoUnit.HOURS),
                BigDecimal.ONE, new BigDecimal("300.00"), "SCHEDULED"
        );
    }

    private List<OutboxEvent> outboxFor(UUID bookingId) {
        return outboxEventRepository.findAll().stream()
                .filter(e -> e.getAggregateId().equals(bookingId.toString()))
                .toList();
    }

    private List<String> pollTopic(String topic, int minCount) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-verifier-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );
        List<String> results = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 15000L;
            while (results.size() < minCount && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> record : records) {
                    results.add(record.value());
                }
            }
        }
        return results;
    }

    private void awaitCondition(java.util.function.BooleanSupplier condition, Duration timeout) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(200);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
