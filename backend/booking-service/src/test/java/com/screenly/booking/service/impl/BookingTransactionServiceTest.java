package com.screenly.booking.service.impl;

import com.screenly.booking.client.CatalogShowDto;
import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingRecoveryTask;
import com.screenly.booking.entity.BookingSeat;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.entity.OutboxEvent;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.entity.RecoveryTaskType;
import com.screenly.booking.entity.ReservationMode;
import com.screenly.booking.event.KafkaTopicConfig;
import com.screenly.booking.repository.BookingRecoveryTaskRepository;
import com.screenly.booking.repository.BookingRepository;
import com.screenly.booking.repository.OutboxEventRepository;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ForbiddenException;
import com.screenly.common.exception.TooManyRequestsException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@SpringBootTest
@ActiveProfiles("test")
class BookingTransactionServiceTest {

    @Autowired
    private BookingTransactionService transactionService;

    @Autowired
    private BookingRepository bookingRepository;

    @Autowired
    private BookingRecoveryTaskRepository recoveryTaskRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Test
    void cancelAndExpiryShouldAtomicallyCreateOutboxAndDurableRecoveryTaskWithoutDuplicating() {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        CatalogShowDto show = sampleShow(showId);

        // 1. SYNC_HTTP booking persists mode SYNC_HTTP, no premature reservation event
        BookingResponse syncCreated = transactionService.createPendingBooking(
                "SCR-20261214-TX01", userId, "user@screenly.dev", "idem-sync", "hash-1", show,
                List.of(BookingSeat.builder().seatNumber("A1").seatTier("REGULAR").price(new BigDecimal("250.00")).build()),
                new BigDecimal("250.00"), Instant.now().plusSeconds(300), false, "corr-tx1"
        );
        assertThat(syncCreated.status()).isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        assertThat(bookingRepository.findById(syncCreated.id()).orElseThrow().getReservationMode())
                .isEqualTo(ReservationMode.SYNC_HTTP);
        assertThat(outboxFor(syncCreated.id())).isEmpty();

        BookingTransactionService.AwaitingPaymentResult awaiting =
                transactionService.markAwaitingPayment(syncCreated.id(), Instant.now().plusSeconds(300), "corr-tx1");
        assertThat(awaiting.transitioned()).isTrue();
        assertThat(awaiting.response().status()).isEqualTo(BookingStatus.AWAITING_PAYMENT);
        assertThat(outboxFor(syncCreated.id()))
                .extracting(OutboxEvent::getTopic)
                .containsExactly(KafkaTopics.BOOKING_CREATED);

        // 2. ASYNC_EVENT booking persists mode ASYNC_EVENT + SeatReservationRequestedEvent
        BookingResponse asyncCreated = transactionService.createPendingBooking(
                "SCR-20261214-TX02", userId, "user@screenly.dev", "idem-async", "hash-2", show,
                List.of(BookingSeat.builder().seatNumber("A2").seatTier("REGULAR").price(new BigDecimal("250.00")).build()),
                new BigDecimal("250.00"), Instant.now().plusSeconds(300), true, "corr-tx2"
        );
        assertThat(outboxFor(asyncCreated.id()))
                .extracting(OutboxEvent::getTopic)
                .containsExactly(KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC);
        assertThat(bookingRepository.findById(asyncCreated.id()).orElseThrow().getReservationMode())
                .isEqualTo(ReservationMode.ASYNC_EVENT);

        assertThatThrownBy(() -> transactionService.cancelBooking(syncCreated.id(), UUID.randomUUID(), false, "nope", "corr-tx1"))
                .isInstanceOf(ForbiddenException.class);

        // 3. Cancellation atomically creates BookingCancelledEvent + single SEAT_RELEASE task
        BookingTransactionService.CancelResult firstCancel = transactionService.cancelBooking(
                syncCreated.id(), userId, false, "User changed plans", "corr-tx1"
        );
        assertThat(firstCancel.transitioned()).isTrue();
        assertThat(firstCancel.response().dto().status()).isEqualTo(BookingStatus.CANCELLED);

        BookingRecoveryTask cancelTask = recoveryTaskRepository
                .findByBookingIdAndTaskType(syncCreated.id(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow();
        assertThat(cancelTask.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(cancelTask.getIdempotencyKey()).isEqualTo("release-" + syncCreated.id());

        // Repeated cancellation returns idempotently without duplicating tasks or outbox events
        BookingTransactionService.CancelResult secondCancel = transactionService.cancelBooking(
                syncCreated.id(), userId, false, "Duplicate cancel", "corr-tx1"
        );
        assertThat(secondCancel.transitioned()).isFalse();
        assertThat(outboxFor(syncCreated.id()).stream().filter(e -> KafkaTopics.BOOKING_CANCELLED.equals(e.getTopic())).count())
                .isEqualTo(1);
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(syncCreated.id(), RecoveryTaskType.SEAT_RELEASE)).isPresent();

        // 4. Expiration atomically persists EXPIRED, expiredAt (without altering expiresAt), outbox, and SEAT_RELEASE task
        Instant originalDeadline = bookingRepository.findById(asyncCreated.id()).orElseThrow().getExpiresAt();
        assertThat(transactionService.expireIfEligible(asyncCreated.id(), "corr-exp")).isTrue();
        assertThat(transactionService.expireIfEligible(asyncCreated.id(), "corr-exp")).isFalse();

        Booking expiredBooking = bookingRepository.findById(asyncCreated.id()).orElseThrow();
        assertThat(expiredBooking.getStatus()).isEqualTo(BookingStatus.EXPIRED);
        assertThat(expiredBooking.getExpiredAt()).isNotNull();
        assertThat(expiredBooking.getExpiresAt()).isEqualTo(originalDeadline);
        assertThat(outboxFor(asyncCreated.id()))
                .extracting(OutboxEvent::getTopic)
                .contains(KafkaTopics.BOOKING_EXPIRED);
        BookingRecoveryTask expireTask = recoveryTaskRepository
                .findByBookingIdAndTaskType(asyncCreated.id(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow();
        assertThat(expireTask.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
    }

    @Test
    void confirmedBookingCannotBeCancelledExpiredOrReleased() {
        Booking confirmed = bookingRepository.saveAndFlush(Booking.builder()
                .bookingReference("SCR-20261214-CONF")
                .userId(UUID.randomUUID())
                .userEmail("user@screenly.dev")
                .showId(UUID.randomUUID())
                .eventId(UUID.randomUUID())
                .eventTitle("Symphony")
                .venueName("Arena")
                .screenName("Hall 1")
                .showStartTime(Instant.now().plus(1, ChronoUnit.DAYS))
                .totalAmount(new BigDecimal("600.00"))
                .currency("INR")
                .status(BookingStatus.CONFIRMED)
                .reservationMode(ReservationMode.SYNC_HTTP)
                .expiresAt(Instant.now().minusSeconds(60))
                .build());

        assertThatThrownBy(() -> transactionService.cancelBooking(
                confirmed.getId(), confirmed.getUserId(), false, "Want refund", "corr-conf"))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("Confirmed bookings");

        assertThat(transactionService.expireIfEligible(confirmed.getId(), "corr-conf")).isFalse();
        assertThat(bookingRepository.findById(confirmed.getId()).orElseThrow().getStatus())
                .isEqualTo(BookingStatus.CONFIRMED);

        transactionService.scheduleCompensatingRelease(confirmed.getId(), "Should not release confirmed");
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(confirmed.getId(), RecoveryTaskType.SEAT_RELEASE))
                .isEmpty();

        // Even if a stale SEAT_RELEASE task existed before payment confirmation, claiming skips release
        recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(confirmed.getId())
                .taskType(RecoveryTaskType.SEAT_RELEASE)
                .idempotencyKey("release-" + confirmed.getId())
                .status(RecoveryTaskStatus.PENDING)
                .nextAttemptAt(Instant.now().minusSeconds(5))
                .build());
        Optional<BookingTransactionService.ClaimedRecoveryTask> claimed =
                transactionService.claimSingleSeatReleaseTask(confirmed.getId(), 120000L);
        assertThat(claimed).isEmpty();
        assertThat(recoveryTaskRepository.findByBookingIdAndTaskType(confirmed.getId(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow().getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
    }

    @Test
    void exponentialBackoffRetryExhaustionReopenAndLeaseOwnershipShouldWorkSafely() {
        BookingResponse created = transactionService.createPendingBooking(
                "SCR-20261214-BACK", UUID.randomUUID(), "retry@screenly.dev", null, null,
                sampleShow(UUID.randomUUID()),
                List.of(BookingSeat.builder().seatNumber("B1").seatTier("VIP").price(new BigDecimal("400.00")).build()),
                new BigDecimal("400.00"), Instant.now().plusSeconds(300), false, "corr-back"
        );
        transactionService.cancelBooking(created.id(), created.userId(), false, "Testing retry", "corr-back");

        BookingTransactionService.ClaimedRecoveryTask claimed =
                transactionService.claimSingleSeatReleaseTask(created.id(), 120000L).orElseThrow();
        assertThat(claimed.idempotencyKey()).isEqualTo("release-" + created.id());
        assertThat(claimed.lockedUntil()).isNotNull();

        // Stale lease check fails safely
        assertThat(transactionService.markRecoverySucceeded(claimed.id(), claimed.lockedUntil().plusSeconds(5))).isFalse();

        // Backoff progression: attempt 1 schedules nextAttemptAt in future (~5s)
        BookingTransactionService.RecoveryAttemptOutcome attempt1 =
                transactionService.markRecoveryRetryOrExhausted(claimed, 5000L, 120000L, "503 Service Unavailable");
        assertThat(attempt1.updated()).isTrue();
        assertThat(attempt1.nextStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(attempt1.retryCount()).isEqualTo(1);
        assertThat(attempt1.nextAttemptAt()).isAfter(Instant.now().plusSeconds(3));

        // Exhaust retries (maxRetries = 6): simulate 5 prior retries and 6th failure -> FAILED
        BookingRecoveryTask entity = recoveryTaskRepository.findById(claimed.id()).orElseThrow();
        entity.setRetryCount(5);
        entity.setNextAttemptAt(Instant.now().minusSeconds(1));
        recoveryTaskRepository.saveAndFlush(entity);

        BookingTransactionService.ClaimedRecoveryTask finalClaim =
                transactionService.claimSingleSeatReleaseTask(created.id(), 120000L).orElseThrow();
        BookingTransactionService.RecoveryAttemptOutcome exhausted =
                transactionService.markRecoveryRetryOrExhausted(finalClaim, 5000L, 120000L, "Still 503");
        assertThat(exhausted.updated()).isTrue();
        assertThat(exhausted.nextStatus()).isEqualTo(RecoveryTaskStatus.FAILED);
        assertThat(recoveryTaskRepository.findById(claimed.id()).orElseThrow().getStatus())
                .isEqualTo(RecoveryTaskStatus.FAILED);

        // Reopening from FAILED / SUCCEEDED cleanly creates a fresh runnable PENDING task without violating unique constraint
        transactionService.scheduleCompensatingRelease(created.id(), "Late reservation release needed");
        BookingRecoveryTask reopened = recoveryTaskRepository.findById(claimed.id()).orElseThrow();
        assertThat(reopened.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(reopened.getRetryCount()).isZero();
        assertThat(reopened.getIdempotencyKey()).isEqualTo("release-" + created.id());
    }

    @Test
    void activeBookingLimitShouldAllowUpToMaxAndReleaseQuotaOnTerminalStates() {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        CatalogShowDto show = sampleShow(showId);

        BookingResponse b1 = transactionService.createPendingBooking(
                "SCR-20261214-LIM1", userId, "limit@screenly.dev", "lim-1", "h1", show,
                List.of(BookingSeat.builder().seatNumber("A1").seatTier("REGULAR").price(new BigDecimal("250.00")).build()),
                new BigDecimal("250.00"), Instant.now().plusSeconds(300), false, "corr-lim"
        );
        BookingResponse b2 = transactionService.createPendingBooking(
                "SCR-20261214-LIM2", userId, "limit@screenly.dev", "lim-2", "h2", show,
                List.of(BookingSeat.builder().seatNumber("A2").seatTier("REGULAR").price(new BigDecimal("250.00")).build()),
                new BigDecimal("250.00"), Instant.now().plusSeconds(300), false, "corr-lim"
        );
        transactionService.markAwaitingPayment(b2.id(), Instant.now().plusSeconds(300), "corr-lim");
        BookingResponse b3 = transactionService.createPendingBooking(
                "SCR-20261214-LIM3", userId, "limit@screenly.dev", "lim-3", "h3", show,
                List.of(BookingSeat.builder().seatNumber("A3").seatTier("REGULAR").price(new BigDecimal("250.00")).build()),
                new BigDecimal("250.00"), Instant.now().plusSeconds(300), false, "corr-lim"
        );

        assertThatThrownBy(() -> transactionService.createPendingBooking(
                "SCR-20261214-LIM4", userId, "limit@screenly.dev", "lim-4", "h4", show,
                List.of(BookingSeat.builder().seatNumber("A4").seatTier("REGULAR").price(new BigDecimal("250.00")).build()),
                new BigDecimal("250.00"), Instant.now().plusSeconds(300), false, "corr-lim"
        )).isInstanceOf(TooManyRequestsException.class)
                .extracting(ex -> ((TooManyRequestsException) ex).getErrorCode())
                .isEqualTo("ACTIVE_BOOKING_LIMIT_EXCEEDED");

        // Cancelling one active booking and failing another releases quota
        transactionService.cancelBooking(b1.id(), userId, false, "User cancelled", "corr-lim");
        transactionService.markReservationFailed(b3.id(), "Inventory unavailable", false, "corr-lim");

        BookingResponse b5 = transactionService.createPendingBooking(
                "SCR-20261214-LIM5", userId, "limit@screenly.dev", "lim-5", "h5", show,
                List.of(BookingSeat.builder().seatNumber("A5").seatTier("REGULAR").price(new BigDecimal("250.00")).build()),
                new BigDecimal("250.00"), Instant.now().plusSeconds(300), false, "corr-lim"
        );
        assertThat(b5.status()).isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
    }

    private CatalogShowDto sampleShow(UUID showId) {
        return new CatalogShowDto(
                showId, UUID.randomUUID(), "Midnight Horizon", "MOVIE",
                UUID.randomUUID(), "Grand Plex", "Road", "Bengaluru",
                UUID.randomUUID(), "Audi 1", LocalDate.now().plusDays(1),
                Instant.now().plus(2, ChronoUnit.HOURS), Instant.now().plus(4, ChronoUnit.HOURS),
                BigDecimal.ONE, new BigDecimal("250.00"), "SCHEDULED"
        );
    }

    private List<OutboxEvent> outboxFor(UUID bookingId) {
        return outboxEventRepository.findAll().stream()
                .filter(e -> e.getAggregateId().equals(bookingId.toString()))
                .toList();
    }
}
