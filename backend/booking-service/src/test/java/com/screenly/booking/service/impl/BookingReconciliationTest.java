package com.screenly.booking.service.impl;

import com.screenly.booking.ManualSchedulingTestConfig;
import com.screenly.booking.client.CatalogShowDto;
import com.screenly.booking.client.InventoryReservationStatus;
import com.screenly.booking.client.SeatInventoryClient;
import com.screenly.booking.client.SeatReleaseOutcome;
import com.screenly.booking.client.SeatReservationLookupResult;
import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingRecoveryTask;
import com.screenly.booking.entity.BookingSeat;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.entity.OutboxEvent;
import com.screenly.booking.entity.OutboxStatus;
import com.screenly.booking.entity.ProcessedEvent;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.entity.RecoveryTaskType;
import com.screenly.booking.entity.ReservationMode;
import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.booking.repository.BookingRecoveryTaskRepository;
import com.screenly.booking.repository.BookingRepository;
import com.screenly.booking.repository.OutboxEventRepository;
import com.screenly.booking.repository.ProcessedEventRepository;
import com.screenly.common.event.KafkaTopics;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringBootTest(properties = {
        "screenly.scheduling.enabled=true",
        "screenly.outbox.poll-interval-ms=600000",
        "screenly.booking.expiry-poll-interval-ms=600000",
        "screenly.booking.recovery.poll-interval-ms=600000",
        "screenly.booking.reconciliation.poll-interval-ms=600000"
})
@ActiveProfiles("test")
@Import(ManualSchedulingTestConfig.class)
class BookingReconciliationTest {

    @MockitoBean
    private SeatInventoryClient seatInventoryClient;

    @Autowired
    private BookingTransactionService transactionService;

    @Autowired
    private BookingStaleLockScheduler staleLockScheduler;

    @Autowired
    private BookingReconciliationExecutor reconciliationExecutor;

    @Autowired
    private BookingExpirationScheduler expirationScheduler;

    @Autowired
    private BookingRepository bookingRepository;

    @Autowired
    private BookingRecoveryTaskRepository recoveryTaskRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired(required = false)
    private MeterRegistry meterRegistry;

    @BeforeEach
    void resetState() {
        reset(seatInventoryClient);
        recoveryTaskRepository.deleteAllInBatch();
        outboxEventRepository.deleteAllInBatch();
        processedEventRepository.deleteAllInBatch();
        bookingRepository.deleteAll();
    }

    @Test
    void syncHttpDecisionRulesShouldHandleReservedReleasedExpiredConfirmedNotFoundAndErrors() {
        reset(seatInventoryClient);

        // 1. SYNC_HTTP + RESERVED (unexpired) -> AWAITING_PAYMENT, expiresAt capped at min(original, lockExpiresAt)
        BookingResponse reservedSync = createBooking("SCR-REC-S1", false, 300);
        Instant originalExpiry = bookingRepository.findById(reservedSync.id()).orElseThrow().getExpiresAt();
        backdateBookingCreatedAt(reservedSync.id(), 30);

        Instant extendedLockExpiry = originalExpiry.plusSeconds(180);
        when(seatInventoryClient.getReservationStatus(eq(reservedSync.id()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        reservedSync.id(), reservedSync.showId(), InventoryReservationStatus.RESERVED,
                        List.of("A1"), extendedLockExpiry
                ));

        staleLockScheduler.reconcileStaleBookings();

        Booking promoted = bookingRepository.findById(reservedSync.id()).orElseThrow();
        assertThat(promoted.getStatus()).isEqualTo(BookingStatus.AWAITING_PAYMENT);
        assertThat(promoted.getExpiresAt()).isEqualTo(originalExpiry);
        assertThat(outboxTopics(reservedSync.id())).contains(KafkaTopics.BOOKING_CREATED);
        assertThat(reconcileTask(reservedSync.id()).getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);

        // 2. SYNC_HTTP + RESERVED but original booking expiresAt already elapsed -> EXPIRED + SEAT_RELEASE
        BookingResponse expiredWindow = createBooking("SCR-REC-S2", false, 300);
        backdateBookingCreatedAt(expiredWindow.id(), 400);
        updateBookingExpiresAt(expiredWindow.id(), Instant.now().minusSeconds(10));
        when(seatInventoryClient.getReservationStatus(eq(expiredWindow.id()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        expiredWindow.id(), expiredWindow.showId(), InventoryReservationStatus.RESERVED,
                        List.of("A1"), Instant.now().plusSeconds(120)
                ));
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(expiredWindow.id()), any(), anyString(), any()))
                .thenReturn(SeatReleaseOutcome.RELEASED);

        staleLockScheduler.reconcileStaleBookings();

        Booking expiredBooking = bookingRepository.findById(expiredWindow.id()).orElseThrow();
        assertThat(expiredBooking.getStatus()).isEqualTo(BookingStatus.EXPIRED);
        assertThat(expiredBooking.getExpiredAt()).isNotNull();
        assertThat(outboxTopics(expiredWindow.id())).contains(KafkaTopics.BOOKING_EXPIRED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(expiredWindow.id(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);

        // 3. SYNC_HTTP + RELEASED -> FAILED without creating SEAT_RELEASE
        BookingResponse releasedSync = createBooking("SCR-REC-S3", false, 300);
        backdateBookingCreatedAt(releasedSync.id(), 30);
        when(seatInventoryClient.getReservationStatus(eq(releasedSync.id()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        releasedSync.id(), releasedSync.showId(), InventoryReservationStatus.RELEASED,
                        List.of(), null
                ));

        staleLockScheduler.reconcileStaleBookings();

        assertThat(bookingRepository.findById(releasedSync.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.FAILED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(releasedSync.id(), RecoveryTaskType.SEAT_RELEASE))
                .isEmpty();

        // 4. SYNC_HTTP + EXPIRED -> EXPIRED without unnecessary SEAT_RELEASE
        BookingResponse expiredSync = createBooking("SCR-REC-S4", false, 300);
        backdateBookingCreatedAt(expiredSync.id(), 30);
        when(seatInventoryClient.getReservationStatus(eq(expiredSync.id()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        expiredSync.id(), expiredSync.showId(), InventoryReservationStatus.EXPIRED,
                        List.of(), null
                ));

        staleLockScheduler.reconcileStaleBookings();

        assertThat(bookingRepository.findById(expiredSync.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.EXPIRED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(expiredSync.id(), RecoveryTaskType.SEAT_RELEASE))
                .isEmpty();

        // 5. SYNC_HTTP + CONFIRMED anomaly -> never release, booking untouched, reconcile task FAILED
        BookingResponse confirmedAnomaly = createBooking("SCR-REC-S5", false, 300);
        backdateBookingCreatedAt(confirmedAnomaly.id(), 30);
        when(seatInventoryClient.getReservationStatus(eq(confirmedAnomaly.id()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        confirmedAnomaly.id(), confirmedAnomaly.showId(), InventoryReservationStatus.CONFIRMED,
                        List.of("A1"), null
                ));

        staleLockScheduler.reconcileStaleBookings();

        assertThat(bookingRepository.findById(confirmedAnomaly.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(reconcileTask(confirmedAnomaly.id()).getStatus()).isEqualTo(RecoveryTaskStatus.FAILED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(confirmedAnomaly.id(), RecoveryTaskType.SEAT_RELEASE))
                .isEmpty();
        verify(seatInventoryClient, never()).releaseSeatsWithOutcome(eq(confirmedAnomaly.id()), any(), any(), any());

        // 6. SYNC_HTTP + NOT_FOUND past grace -> FAILED without SEAT_RELEASE
        BookingResponse notFoundAbandoned = createBooking("SCR-REC-S6", false, 300);
        backdateBookingCreatedAt(notFoundAbandoned.id(), 30);
        when(seatInventoryClient.getReservationStatus(eq(notFoundAbandoned.id()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(notFoundAbandoned.id()));

        staleLockScheduler.reconcileStaleBookings();

        assertThat(bookingRepository.findById(notFoundAbandoned.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.FAILED);
        assertThat(reconcileTask(notFoundAbandoned.id()).getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);

        // 7. SYNC_HTTP + Infrastructure error -> stays PENDING_SEAT_LOCK and schedules backoff retry
        BookingResponse infraError = createBooking("SCR-REC-S7", false, 300);
        backdateBookingCreatedAt(infraError.id(), 30);
        when(seatInventoryClient.getReservationStatus(eq(infraError.id()), anyString()))
                .thenThrow(new DownstreamServiceException("Inventory 503"));

        staleLockScheduler.reconcileStaleBookings();

        assertThat(bookingRepository.findById(infraError.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        BookingRecoveryTask retryTask = reconcileTask(infraError.id());
        assertThat(retryTask.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(retryTask.getRetryCount()).isEqualTo(1);
        assertThat(retryTask.getNextAttemptAt()).isAfter(Instant.now());

        // 8. SYNC_HTTP + NOT_FOUND while within syncAbandonGraceMs (e.g. 5s old when syncAbandonGraceMs=15s) -> waits instead of failing
        BookingResponse freshNotFound = createBooking("SCR-REC-S8", false, 300);
        backdateBookingCreatedAt(freshNotFound.id(), 5);
        recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(freshNotFound.id())
                .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                .idempotencyKey("reconcile-" + freshNotFound.id())
                .status(RecoveryTaskStatus.PENDING)
                .nextAttemptAt(Instant.now().truncatedTo(ChronoUnit.MILLIS).minusSeconds(1))
                .build());
        when(seatInventoryClient.getReservationStatus(eq(freshNotFound.id()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(freshNotFound.id()));

        staleLockScheduler.reconcileStaleBookings();

        assertThat(bookingRepository.findById(freshNotFound.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(reconcileTask(freshNotFound.id()).getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);

        // 9. Late markAwaitingPayment on EXPIRED / FAILED bookings schedules SEAT_RELEASE compensation
        BookingResponse expiredForLate = createBooking("SCR-REC-LATE-EXP", true, 300);
        transactionService.expireIfEligible(expiredForLate.id(), "corr-exp-late");
        BookingResponse failedForLate = createBooking("SCR-REC-LATE-FAIL", true, 300);
        transactionService.markReservationFailed(failedForLate.id(), "Failed earlier", false, "corr-fail-late");

        BookingTransactionService.AwaitingPaymentResult expOutcome =
                transactionService.markAwaitingPayment(expiredForLate.id(), Instant.now().plusSeconds(200), "corr-late-1");
        BookingTransactionService.AwaitingPaymentResult failOutcome =
                transactionService.markAwaitingPayment(failedForLate.id(), Instant.now().plusSeconds(200), "corr-late-2");
        assertThat(expOutcome.compensationScheduled()).isTrue();
        assertThat(failOutcome.compensationScheduled()).isTrue();
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(expiredForLate.id(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(failedForLate.id(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
    }

    @Test
    void asyncEventRulesShouldRespectOutboxAndNeverTreatNotFoundAsFailure() {
        reset(seatInventoryClient);

        // 1. ASYNC_EVENT with PENDING outbox -> waits without calling Inventory HTTP
        BookingResponse pendingOutbox = createBooking("SCR-REC-A1", true, 300);
        backdateBookingCreatedAt(pendingOutbox.id(), 30);

        staleLockScheduler.reconcileStaleBookings();

        verify(seatInventoryClient, never()).getReservationStatus(eq(pendingOutbox.id()), any());
        assertThat(bookingRepository.findById(pendingOutbox.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(reconcileTask(pendingOutbox.id()).getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);

        // 2. ASYNC_EVENT with PUBLISHED outbox + Inventory NOT_FOUND -> waits and does NOT mark FAILED
        BookingResponse publishedNotFound = createBooking("SCR-REC-A2", true, 300);
        backdateBookingCreatedAt(publishedNotFound.id(), 30);
        setOutboxStatus(publishedNotFound.id(), OutboxStatus.PUBLISHED, Instant.now().minusSeconds(10));
        when(seatInventoryClient.getReservationStatus(eq(publishedNotFound.id()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(publishedNotFound.id()));

        staleLockScheduler.reconcileStaleBookings();

        assertThat(bookingRepository.findById(publishedNotFound.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(reconcileTask(publishedNotFound.id()).getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(reconcileTask(publishedNotFound.id()).getRetryCount()).isZero();
        assertThat(reconcileTask(publishedNotFound.id()).getNextAttemptAt()).isAfter(Instant.now());

        // 3. ASYNC_EVENT with FAILED outbox + Inventory NOT_FOUND -> ambiguous publication, does NOT fail booking
        BookingResponse failedOutboxNotFound = createBooking("SCR-REC-A3", true, 300);
        backdateBookingCreatedAt(failedOutboxNotFound.id(), 30);
        setOutboxStatus(failedOutboxNotFound.id(), OutboxStatus.FAILED, null);
        when(seatInventoryClient.getReservationStatus(eq(failedOutboxNotFound.id()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(failedOutboxNotFound.id()));

        staleLockScheduler.reconcileStaleBookings();

        assertThat(bookingRepository.findById(failedOutboxNotFound.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(reconcileTask(failedOutboxNotFound.id()).getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);

        // 4. ASYNC_EVENT with PUBLISHED outbox + Inventory RESERVED -> recovers to AWAITING_PAYMENT
        BookingResponse publishedReserved = createBooking("SCR-REC-A4", true, 300);
        backdateBookingCreatedAt(publishedReserved.id(), 30);
        setOutboxStatus(publishedReserved.id(), OutboxStatus.PUBLISHED, Instant.now().minusSeconds(15));
        Instant lockExp = bookingRepository.findById(publishedReserved.id()).orElseThrow().getExpiresAt().minusSeconds(5);
        when(seatInventoryClient.getReservationStatus(eq(publishedReserved.id()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        publishedReserved.id(), publishedReserved.showId(), InventoryReservationStatus.RESERVED,
                        List.of("A1"), lockExp
                ));

        staleLockScheduler.reconcileStaleBookings();

        Booking recoveredAsync = bookingRepository.findById(publishedReserved.id()).orElseThrow();
        assertThat(recoveredAsync.getStatus()).isEqualTo(BookingStatus.AWAITING_PAYMENT);
        assertThat(recoveredAsync.getExpiresAt()).isEqualTo(lockExp);
        assertThat(reconcileTask(publishedReserved.id()).getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
    }

    @Test
    void leaseLossDuringTx2ShouldRollbackAllBookingAndOutboxMutations() {
        reset(seatInventoryClient);

        BookingResponse booking = createBooking("SCR-REC-LEASE", false, 300);
        Instant staleLease = Instant.now().truncatedTo(ChronoUnit.MILLIS).plusSeconds(60);
        BookingRecoveryTask task = recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(booking.id())
                .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                .idempotencyKey("reconcile-" + booking.id())
                .status(RecoveryTaskStatus.PROCESSING)
                .lockedUntil(staleLease.plusSeconds(30)) // Different lease in DB simulates reclamation by newer worker
                .nextAttemptAt(Instant.now().truncatedTo(ChronoUnit.MILLIS))
                .build());

        BookingTransactionService.ClaimedReconciliationTask staleClaim =
                new BookingTransactionService.ClaimedReconciliationTask(
                        task.getId(),
                        booking.id(),
                        task.getIdempotencyKey(),
                        ReservationMode.SYNC_HTTP,
                        BookingStatus.PENDING_SEAT_LOCK,
                        Instant.now().minusSeconds(30),
                        Instant.now().plusSeconds(270),
                        false,
                        null,
                        0,
                        null,
                        List.of(),
                        0,
                        8,
                        staleLease
                );

        when(seatInventoryClient.getReservationStatus(eq(booking.id()), anyString()))
                .thenReturn(new SeatReservationLookupResult(
                        booking.id(), booking.showId(), InventoryReservationStatus.RESERVED,
                        List.of("A1"), Instant.now().plusSeconds(250)
                ));

        reconciliationExecutor.reconcileClaimedTask(staleClaim);

        // TX2 aborted completely: booking remains PENDING_SEAT_LOCK and no BookingCreatedEvent was written
        assertThat(bookingRepository.findById(booking.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(outboxTopics(booking.id())).isEmpty();
        assertThat(recoveryTaskRepository.findById(task.getId()).orElseThrow().getStatus())
                .isEqualTo(RecoveryTaskStatus.PROCESSING);
        if (meterRegistry != null) {
            assertThat(meterRegistry.find("screenly.booking.reconciliation.outcome")
                    .tag("result", "LEASE_LOST").counter()).isNotNull();
        }
    }

    @Test
    void publishedNotFoundShouldRemainEligibleUntilExpiryWhileTransientErrorsStayBounded() {
        reset(seatInventoryClient);

        // 1. ASYNC_EVENT + PUBLISHED + NOT_FOUND across 10 cycles (> maxRetries=8) never exhausts to FAILED
        BookingResponse asyncPublished = createBooking("SCR-REC-WAIT", true, 300);
        backdateBookingCreatedAt(asyncPublished.id(), 30);
        setOutboxStatus(asyncPublished.id(), OutboxStatus.PUBLISHED, Instant.now().minusSeconds(15));
        when(seatInventoryClient.getReservationStatus(eq(asyncPublished.id()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(asyncPublished.id()));

        Instant originalExpiry = bookingRepository.findById(asyncPublished.id()).orElseThrow().getExpiresAt();
        staleLockScheduler.reconcileStaleBookings();
        for (int cycle = 0; cycle < 10; cycle++) {
            BookingRecoveryTask task = reconcileTask(asyncPublished.id());
            assertThat(task.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
            assertThat(task.getRetryCount()).isZero();
            assertThat(task.getNextAttemptAt()).isAfter(Instant.now().minusSeconds(1));
            assertThat(task.getNextAttemptAt()).isBeforeOrEqualTo(originalExpiry);

            task.setNextAttemptAt(Instant.now().truncatedTo(ChronoUnit.MILLIS).minusSeconds(1));
            recoveryTaskRepository.saveAndFlush(task);
            reconciliationExecutor.processDueReconciliationBatch(15, 120000L);
        }

        Booking stillPendingAsync = bookingRepository.findById(asyncPublished.id()).orElseThrow();
        assertThat(stillPendingAsync.getStatus()).isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(stillPendingAsync.getExpiresAt()).isEqualTo(originalExpiry);
        assertThat(reconcileTask(asyncPublished.id()).getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);

        // 2. Transient Inventory 503 uses bounded retries up to maxRetries=8 without falsely failing Booking
        BookingResponse transientErr = createBooking("SCR-REC-INFRA", true, 300);
        backdateBookingCreatedAt(transientErr.id(), 30);
        setOutboxStatus(transientErr.id(), OutboxStatus.PUBLISHED, Instant.now().minusSeconds(15));
        when(seatInventoryClient.getReservationStatus(eq(transientErr.id()), anyString()))
                .thenThrow(new DownstreamServiceException("503 Unavailable"));

        staleLockScheduler.reconcileStaleBookings();
        for (int attempt = 1; attempt < 8; attempt++) {
            BookingRecoveryTask task = reconcileTask(transientErr.id());
            assertThat(task.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
            assertThat(task.getRetryCount()).isEqualTo(attempt);
            task.setNextAttemptAt(Instant.now().truncatedTo(ChronoUnit.MILLIS).minusSeconds(1));
            recoveryTaskRepository.saveAndFlush(task);
            reconciliationExecutor.processDueReconciliationBatch(15, 120000L);
        }

        assertThat(reconcileTask(transientErr.id()).getStatus()).isEqualTo(RecoveryTaskStatus.FAILED);
        assertThat(bookingRepository.findById(transientErr.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);

        // 3. Authoritative expiration expires both bookings cleanly and schedules/executes SEAT_RELEASE
        updateBookingExpiresAt(asyncPublished.id(), Instant.now().minusSeconds(5));
        updateBookingExpiresAt(transientErr.id(), Instant.now().minusSeconds(5));
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(asyncPublished.id()), any(), anyString(), any()))
                .thenReturn(SeatReleaseOutcome.ALREADY_ABSENT);
        when(seatInventoryClient.releaseSeatsWithOutcome(eq(transientErr.id()), any(), anyString(), any()))
                .thenReturn(SeatReleaseOutcome.RELEASED);

        expirationScheduler.expireOverdueBookings();

        assertThat(bookingRepository.findById(asyncPublished.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.EXPIRED);
        assertThat(bookingRepository.findById(transientErr.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.EXPIRED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(asyncPublished.id(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(transientErr.id(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
    }

    @Test
    void completeOnlyInvariantShouldKeepPendingUnexpiredBookingTaskActiveAndPreserveLeaseFencing() {
        BookingResponse pending = createBooking("SCR-REC-COMP", false, 300);
        Instant lease = Instant.now().truncatedTo(ChronoUnit.MILLIS).plusSeconds(120);
        BookingRecoveryTask task = recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(pending.id())
                .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                .idempotencyKey("reconcile-" + pending.id())
                .status(RecoveryTaskStatus.PROCESSING)
                .lockedUntil(lease)
                .nextAttemptAt(Instant.now().truncatedTo(ChronoUnit.MILLIS))
                .build());

        BookingTransactionService.ClaimedReconciliationTask claimed =
                new BookingTransactionService.ClaimedReconciliationTask(
                        task.getId(), pending.id(), task.getIdempotencyKey(),
                        ReservationMode.SYNC_HTTP, BookingStatus.PENDING_SEAT_LOCK,
                        Instant.now().minusSeconds(30), Instant.now().plusSeconds(270),
                        false, null, 0, null, List.of(), 0, 8, lease
                );

        BookingTransactionService.ReconciliationTxResult result = transactionService.applyReconciliationOutcome(
                claimed,
                BookingTransactionService.ReconciliationAction.COMPLETE_ONLY,
                null,
                "Unexpected COMPLETE_ONLY",
                "NO_OP",
                5000L,
                60000L
        );

        assertThat(result.taskStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(result.outcomeTag()).isEqualTo("DEFERRED_STILL_PENDING");
        assertThat(reconcileTask(pending.id()).getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(bookingRepository.findById(pending.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);

        // Lease loss on COMPLETE_ONLY still rejects via LeaseLostException
        BookingTransactionService.ClaimedReconciliationTask wrongLeaseClaim =
                new BookingTransactionService.ClaimedReconciliationTask(
                        task.getId(), pending.id(), task.getIdempotencyKey(),
                        ReservationMode.SYNC_HTTP, BookingStatus.PENDING_SEAT_LOCK,
                        Instant.now().minusSeconds(30), Instant.now().plusSeconds(270),
                        false, null, 0, null, List.of(), 0, 8, lease.plusSeconds(10)
                );
        assertThatThrownBy(() -> transactionService.applyReconciliationOutcome(
                wrongLeaseClaim,
                BookingTransactionService.ReconciliationAction.COMPLETE_ONLY,
                null, "Stale worker", "NO_OP", 5000L, 60000L
        )).isInstanceOf(BookingTransactionService.LeaseLostException.class);
    }

    @Test
    void processedEventTypesShouldDriveDistinctDecisionsAndNeverReleaseConfirmedBookings() {
        reset(seatInventoryClient);

        // 1. SeatsReservationFailedEvent + NOT_FOUND -> FAILED (no SEAT_RELEASE)
        BookingResponse failedReply = createBooking("SCR-REC-EVF", true, 300);
        backdateBookingCreatedAt(failedReply.id(), 30);
        setOutboxStatus(failedReply.id(), OutboxStatus.PUBLISHED, Instant.now().minusSeconds(10));
        processedEventRepository.saveAndFlush(ProcessedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("SeatsReservationFailedEvent")
                .bookingId(failedReply.id())
                .processedAt(Instant.now().truncatedTo(ChronoUnit.MILLIS))
                .build());
        when(seatInventoryClient.getReservationStatus(eq(failedReply.id()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(failedReply.id()));

        staleLockScheduler.reconcileStaleBookings();
        assertThat(bookingRepository.findById(failedReply.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.FAILED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(failedReply.id(), RecoveryTaskType.SEAT_RELEASE))
                .isEmpty();

        // 2. SeatsExpiredEvent + NOT_FOUND -> EXPIRED (no SEAT_RELEASE)
        BookingResponse expiredReply = createBooking("SCR-REC-EVE", true, 300);
        backdateBookingCreatedAt(expiredReply.id(), 30);
        setOutboxStatus(expiredReply.id(), OutboxStatus.PUBLISHED, Instant.now().minusSeconds(10));
        processedEventRepository.saveAndFlush(ProcessedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("SeatsExpiredEvent")
                .bookingId(expiredReply.id())
                .processedAt(Instant.now().truncatedTo(ChronoUnit.MILLIS))
                .build());
        when(seatInventoryClient.getReservationStatus(eq(expiredReply.id()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(expiredReply.id()));

        staleLockScheduler.reconcileStaleBookings();
        assertThat(bookingRepository.findById(expiredReply.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.EXPIRED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(expiredReply.id(), RecoveryTaskType.SEAT_RELEASE))
                .isEmpty();

        // 3. SeatsReservedEvent + NOT_FOUND -> WAIT_ASYNC (not blindly marked FAILED)
        BookingResponse reservedReplyNotFound = createBooking("SCR-REC-EVR", true, 300);
        backdateBookingCreatedAt(reservedReplyNotFound.id(), 30);
        setOutboxStatus(reservedReplyNotFound.id(), OutboxStatus.PUBLISHED, Instant.now().minusSeconds(10));
        processedEventRepository.saveAndFlush(ProcessedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("SeatsReservedEvent")
                .bookingId(reservedReplyNotFound.id())
                .processedAt(Instant.now().truncatedTo(ChronoUnit.MILLIS))
                .build());
        when(seatInventoryClient.getReservationStatus(eq(reservedReplyNotFound.id()), anyString()))
                .thenReturn(SeatReservationLookupResult.notFound(reservedReplyNotFound.id()));

        staleLockScheduler.reconcileStaleBookings();
        assertThat(bookingRepository.findById(reservedReplyNotFound.id()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(reconcileTask(reservedReplyNotFound.id()).getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);

        // 4. Confirmed booking with SeatsReservedEvent -> SUCCEEDED without releasing seats
        Booking confirmed = bookingRepository.saveAndFlush(Booking.builder()
                .bookingReference("SCR-REC-CONF2")
                .userId(UUID.randomUUID())
                .userEmail("conf2@screenly.dev")
                .showId(UUID.randomUUID())
                .eventId(UUID.randomUUID())
                .eventTitle("Confirmed Event")
                .venueName("Arena")
                .screenName("Audi 1")
                .showStartTime(Instant.now().plus(2, ChronoUnit.HOURS))
                .totalAmount(new BigDecimal("300.00"))
                .currency("INR")
                .status(BookingStatus.CONFIRMED)
                .reservationMode(ReservationMode.ASYNC_EVENT)
                .expiresAt(Instant.now().plusSeconds(300))
                .build());
        processedEventRepository.saveAndFlush(ProcessedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("SeatsReservedEvent")
                .bookingId(confirmed.getId())
                .processedAt(Instant.now().truncatedTo(ChronoUnit.MILLIS))
                .build());
        recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(confirmed.getId())
                .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                .idempotencyKey("reconcile-" + confirmed.getId())
                .status(RecoveryTaskStatus.PENDING)
                .nextAttemptAt(Instant.now().truncatedTo(ChronoUnit.MILLIS).minusSeconds(1))
                .build());

        reconciliationExecutor.processDueReconciliationBatch(15, 120000L);
        assertThat(reconcileTask(confirmed.getId()).getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(confirmed.getId(), RecoveryTaskType.SEAT_RELEASE))
                .isEmpty();
    }

    private BookingResponse createBooking(String reference, boolean asyncMode, int ttlSeconds) {
        return transactionService.createPendingBooking(
                reference,
                UUID.randomUUID(),
                "rec-user@screenly.dev",
                null,
                null,
                new CatalogShowDto(
                        UUID.randomUUID(), UUID.randomUUID(), "Horizon of Stars", "MOVIE",
                        UUID.randomUUID(), "Grand IMAX", "Road", "Bengaluru",
                        UUID.randomUUID(), "Audi 1", LocalDate.now().plusDays(1),
                        Instant.now().plus(3, ChronoUnit.HOURS), Instant.now().plus(5, ChronoUnit.HOURS),
                        BigDecimal.ONE, new BigDecimal("250.00"), "SCHEDULED"
                ),
                List.of(BookingSeat.builder().seatNumber("A1").seatTier("REGULAR").price(new BigDecimal("250.00")).build()),
                new BigDecimal("250.00"),
                Instant.now().truncatedTo(ChronoUnit.MILLIS).plusSeconds(ttlSeconds),
                asyncMode,
                "corr-" + reference
        );
    }

    private void backdateBookingCreatedAt(UUID bookingId, long secondsAgo) {
        Instant target = Instant.now().truncatedTo(ChronoUnit.MILLIS).minusSeconds(secondsAgo);
        jdbcTemplate.update("UPDATE bookings SET created_at = ? WHERE id = ?", Timestamp.from(target), bookingId);
    }

    private void updateBookingExpiresAt(UUID bookingId, Instant expiresAt) {
        jdbcTemplate.update("UPDATE bookings SET expires_at = ? WHERE id = ?", Timestamp.from(expiresAt), bookingId);
    }

    private void setOutboxStatus(UUID bookingId, OutboxStatus status, Instant publishedAt) {
        OutboxEvent outbox = outboxEventRepository.findTopByAggregateTypeAndAggregateIdAndEventTypeOrderByCreatedAtDesc(
                "Booking", bookingId.toString(), "SeatReservationRequestedEvent"
        ).orElseThrow();
        outbox.setStatus(status);
        outbox.setPublishedAt(publishedAt);
        outboxEventRepository.saveAndFlush(outbox);
    }

    private BookingRecoveryTask reconcileTask(UUID bookingId) {
        return recoveryTaskRepository.findByBookingIdAndTaskType(bookingId, RecoveryTaskType.STALE_LOCK_RECONCILE)
                .orElseThrow();
    }

    private List<String> outboxTopics(UUID bookingId) {
        return outboxEventRepository.findAll().stream()
                .filter(e -> e.getAggregateId().equals(bookingId.toString()))
                .map(OutboxEvent::getTopic)
                .toList();
    }
}
