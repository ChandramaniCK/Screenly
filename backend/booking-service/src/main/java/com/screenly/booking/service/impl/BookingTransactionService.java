package com.screenly.booking.service.impl;

import com.screenly.booking.client.CatalogShowDto;
import com.screenly.booking.client.InventoryReservationStatus;
import com.screenly.booking.client.SeatReservationLookupResult;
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
import com.screenly.booking.event.BookingOutboxWriter;
import com.screenly.booking.event.KafkaTopicConfig;
import com.screenly.booking.event.SeatReservationRequestedEvent;
import com.screenly.booking.mapper.BookingMapper;
import com.screenly.booking.repository.BookingRecoveryTaskRepository;
import com.screenly.booking.repository.BookingRepository;
import com.screenly.booking.repository.OutboxEventRepository;
import com.screenly.booking.repository.ProcessedEventRepository;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.BookingCancelledEvent;
import com.screenly.common.event.payload.BookingConfirmedEvent;
import com.screenly.common.event.payload.BookingCreatedEvent;
import com.screenly.common.event.payload.BookingExpiredEvent;
import com.screenly.common.event.payload.PaymentFailedEvent;
import com.screenly.common.event.payload.PaymentSuccessEvent;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ForbiddenException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.exception.TooManyRequestsException;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;

/**
 * Encapsulates short database transactions for booking state changes, atomic outbox writes,
 * and durable recovery task tracking, ensuring database locks are never held across HTTP calls.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class BookingTransactionService {

    private static final int MAX_ERROR_LENGTH = 500;

    private final BookingRepository bookingRepository;
    private final BookingRecoveryTaskRepository recoveryTaskRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final BookingOutboxWriter outboxWriter;
    private final BookingMapper bookingMapper;
    private final ObjectProvider<DataSource> dataSourceProvider;

    private volatile Boolean postgresDatabase;

    @Value("${screenly.booking.recovery.max-retries:6}")
    private int defaultRecoveryMaxRetries = 6;

    @Value("${screenly.booking.max-active-per-user:3}")
    private int maxActivePerUser = 3;

    @PersistenceContext
    private EntityManager entityManager;

    public static class LeaseLostException extends RuntimeException {
        public LeaseLostException(String message) {
            super(message);
        }
    }

    public enum ReconciliationAction {
        PROMOTE_AWAITING_PAYMENT,
        MARK_EXPIRED,
        MARK_FAILED,
        WAIT_ASYNC,
        RETRY_BACKOFF,
        PERMANENT_ANOMALY,
        COMPLETE_ONLY
    }

    public record CancelResult(BookingResponseWrapper response, boolean transitioned) {
        public record BookingResponseWrapper(com.screenly.booking.dto.response.BookingResponse dto) {
        }
    }

    public record AwaitingPaymentResult(
            com.screenly.booking.dto.response.BookingResponse response,
            boolean transitioned,
            BookingStatus currentStatus,
            boolean compensationScheduled
    ) {
        public AwaitingPaymentResult(
                com.screenly.booking.dto.response.BookingResponse response,
                boolean transitioned,
                BookingStatus currentStatus
        ) {
            this(response, transitioned, currentStatus, false);
        }
    }

    public record ClaimedReconciliationTask(
            UUID taskId,
            UUID bookingId,
            String idempotencyKey,
            ReservationMode reservationMode,
            BookingStatus snapshotStatus,
            Instant bookingCreatedAt,
            Instant bookingExpiresAt,
            boolean outboxPresent,
            OutboxStatus outboxStatus,
            int outboxRetryCount,
            Instant outboxPublishedAt,
            List<String> processedEventTypes,
            int retryCount,
            int maxRetries,
            Instant lockedUntil
    ) {
        public boolean hasProcessedEvent(String eventType) {
            return processedEventTypes != null && processedEventTypes.contains(eventType);
        }

        public boolean hasSeatsReservedReply() {
            return hasProcessedEvent("SeatsReservedEvent");
        }

        public boolean hasSeatsReservationFailedReply() {
            return hasProcessedEvent("SeatsReservationFailedEvent");
        }

        public boolean hasSeatsExpiredReply() {
            return hasProcessedEvent("SeatsExpiredEvent");
        }

        public int processedReplyCount() {
            return processedEventTypes != null ? processedEventTypes.size() : 0;
        }
    }

    public record ReconciliationClaimBatch(
            List<ClaimedReconciliationTask> tasks,
            int expiredLeaseFailures,
            int expiredLeaseRequeued,
            List<UUID> releaseTriggeredBookingIds
    ) {
        public ReconciliationClaimBatch(
                List<ClaimedReconciliationTask> tasks,
                int expiredLeaseFailures,
                int expiredLeaseRequeued
        ) {
            this(tasks, expiredLeaseFailures, expiredLeaseRequeued, List.of());
        }
    }

    public record ReconciliationTxResult(
            String outcomeTag,
            RecoveryTaskStatus taskStatus,
            boolean triggerImmediateRelease,
            Instant nextAttemptAt
    ) {
    }

    public record ClaimedRecoveryTask(
            UUID id,
            UUID bookingId,
            RecoveryTaskType taskType,
            String idempotencyKey,
            String reason,
            int retryCount,
            int maxRetries,
            Instant lockedUntil,
            UUID sourceEventId,
            String sourceEventType,
            String transactionReference
    ) {
        public ClaimedRecoveryTask(
                UUID id,
                UUID bookingId,
                RecoveryTaskType taskType,
                String idempotencyKey,
                String reason,
                int retryCount,
                int maxRetries,
                Instant lockedUntil
        ) {
            this(id, bookingId, taskType, idempotencyKey, reason, retryCount, maxRetries, lockedUntil, null, null, null);
        }
    }

    public enum PaymentConfirmBeginAction {
        CLAIMED,
        ALREADY_PROCESSED,
        IN_FLIGHT,
        MISMATCH_RECONCILE,
        NOT_FOUND
    }

    public record PaymentConfirmBeginResult(
            PaymentConfirmBeginAction action,
            ClaimedRecoveryTask task,
            BookingStatus bookingStatus
    ) {
    }

    public record PaymentReconcileOutcome(
            boolean splitBrainAnomaly,
            boolean releaseTriggered,
            RecoveryTaskStatus taskStatus,
            boolean refundQueued,
            boolean confirmHealed
    ) {
        public PaymentReconcileOutcome(
                boolean splitBrainAnomaly,
                boolean releaseTriggered,
                RecoveryTaskStatus taskStatus
        ) {
            this(splitBrainAnomaly, releaseTriggered, taskStatus, false, false);
        }
    }

    public record RecoveryClaimBatch(
            List<ClaimedRecoveryTask> tasks,
            int expiredLeaseFailures,
            int expiredLeaseRequeued
    ) {
    }

    public record RecoveryAttemptOutcome(
            boolean updated,
            RecoveryTaskStatus nextStatus,
            int retryCount,
            Instant nextAttemptAt
    ) {
    }

    @Transactional
    public com.screenly.booking.dto.response.BookingResponse createPendingBooking(
            String bookingReference,
            UUID userId,
            String userEmail,
            String idempotencyKey,
            String requestHash,
            CatalogShowDto show,
            List<BookingSeat> seats,
            BigDecimal totalAmount,
            Instant expiresAt,
            boolean emitReservationRequestEvent,
            String correlationId
    ) {
        acquireUserQuotaLock(userId);

        if (idempotencyKey != null
                && bookingRepository.findWithSeatsByUserIdAndIdempotencyKey(userId, idempotencyKey).isPresent()) {
            throw new DataIntegrityViolationException("Booking already exists for user and idempotency key");
        }

        int limit = Math.max(maxActivePerUser, 1);
        long activeCount = bookingRepository.countByUserIdAndStatusIn(
                userId,
                List.of(BookingStatus.PENDING_SEAT_LOCK, BookingStatus.AWAITING_PAYMENT, BookingStatus.CONFIRMING_PAYMENT)
        );
        if (activeCount >= limit) {
            throw new TooManyRequestsException(
                    "ACTIVE_BOOKING_LIMIT_EXCEEDED",
                    "Maximum active booking limit (" + limit + ") reached"
            );
        }

        Booking booking = Booking.builder()
                .bookingReference(bookingReference)
                .idempotencyKey(idempotencyKey)
                .requestHash(requestHash)
                .userId(userId)
                .userEmail(userEmail)
                .showId(show.id())
                .eventId(show.eventId())
                .eventTitle(show.eventTitle())
                .venueName(show.venueName())
                .screenName(show.screenName())
                .showStartTime(show.startTime())
                .totalAmount(totalAmount)
                .currency("INR")
                .status(BookingStatus.PENDING_SEAT_LOCK)
                .reservationMode(emitReservationRequestEvent ? ReservationMode.ASYNC_EVENT : ReservationMode.SYNC_HTTP)
                .expiresAt(expiresAt)
                .build();

        for (BookingSeat seat : seats) {
            booking.addSeat(seat);
        }

        Booking saved = bookingRepository.saveAndFlush(booking);

        if (emitReservationRequestEvent) {
            List<String> seatNumbers = saved.getSeats().stream().map(BookingSeat::getSeatNumber).toList();
            SeatReservationRequestedEvent reservationRequestedEvent = new SeatReservationRequestedEvent(
                    saved.getId(),
                    saved.getBookingReference(),
                    saved.getUserId(),
                    saved.getUserEmail(),
                    saved.getShowId(),
                    seatNumbers,
                    saved.getTotalAmount(),
                    saved.getCurrency(),
                    saved.getExpiresAt()
            );

            outboxWriter.enqueue(
                    "Booking",
                    saved.getId().toString(),
                    "SeatReservationRequestedEvent",
                    KafkaTopicConfig.SEAT_RESERVATION_REQUESTED_TOPIC,
                    correlationId,
                    reservationRequestedEvent
            );
        }

        return bookingMapper.toBookingResponse(saved);
    }

    @Transactional
    public AwaitingPaymentResult markAwaitingPayment(
            UUID bookingId,
            Instant lockExpiresAt,
            String correlationId
    ) {
        Booking booking = bookingRepository.findForUpdateById(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Booking not found: " + bookingId));

        Instant now = currentMillis();
        if (booking.getStatus() == BookingStatus.AWAITING_PAYMENT) {
            return new AwaitingPaymentResult(
                    bookingMapper.toBookingResponse(booking),
                    false,
                    BookingStatus.AWAITING_PAYMENT,
                    false
            );
        }
        if (booking.getStatus() == BookingStatus.CONFIRMED || booking.getStatus() == BookingStatus.CONFIRMING_PAYMENT) {
            log.info("Ignoring transition to AWAITING_PAYMENT for booking {} in state {}", bookingId, booking.getStatus());
            return new AwaitingPaymentResult(
                    bookingMapper.toBookingResponse(booking),
                    false,
                    booking.getStatus(),
                    false
            );
        }
        if (booking.getStatus() != BookingStatus.PENDING_SEAT_LOCK) {
            log.info("Late reservation success arrived for booking {} in state {}; scheduling compensating release",
                    bookingId, booking.getStatus());
            enqueueOrReopenSeatRelease(
                    bookingId,
                    "Compensating release after late reservation while booking was " + booking.getStatus(),
                    now
            );
            return new AwaitingPaymentResult(
                    bookingMapper.toBookingResponse(booking),
                    false,
                    booking.getStatus(),
                    true
            );
        }

        boolean originalExpired = !booking.getExpiresAt().isAfter(now);
        boolean lockExpired = lockExpiresAt != null && !lockExpiresAt.isAfter(now);
        if (originalExpired || lockExpired) {
            log.info("Booking {} expiry already elapsed before promoting to AWAITING_PAYMENT; expiring with seat release",
                    bookingId);
            expireBookingEntity(booking, correlationId, now);
            return new AwaitingPaymentResult(
                    bookingMapper.toBookingResponse(booking),
                    false,
                    BookingStatus.EXPIRED,
                    true
            );
        }

        Instant effectiveExpiry = (lockExpiresAt != null && lockExpiresAt.isBefore(booking.getExpiresAt()))
                ? lockExpiresAt
                : booking.getExpiresAt();
        booking.setStatus(BookingStatus.AWAITING_PAYMENT);
        booking.setExpiresAt(effectiveExpiry);
        Booking saved = bookingRepository.save(booking);

        List<String> seatNumbers = saved.getSeats().stream().map(BookingSeat::getSeatNumber).toList();
        BookingCreatedEvent createdEvent = new BookingCreatedEvent(
                saved.getId(),
                saved.getBookingReference(),
                saved.getUserId(),
                saved.getUserEmail(),
                saved.getShowId(),
                seatNumbers,
                saved.getTotalAmount(),
                saved.getCurrency(),
                saved.getExpiresAt()
        );
        outboxWriter.enqueue(
                "Booking",
                saved.getId().toString(),
                "BookingCreatedEvent",
                KafkaTopics.BOOKING_CREATED,
                correlationId,
                createdEvent
        );

        return new AwaitingPaymentResult(
                bookingMapper.toBookingResponse(saved),
                true,
                BookingStatus.AWAITING_PAYMENT,
                false
        );
    }

    @Transactional
    public void markReservationFailed(
            UUID bookingId,
            String reason,
            boolean emitCancellationEvent,
            String correlationId
    ) {
        Booking booking = bookingRepository.findForUpdateById(bookingId).orElse(null);
        if (booking == null) {
            log.warn("Cannot mark missing booking {} as FAILED", bookingId);
            return;
        }

        if (booking.getStatus() != BookingStatus.PENDING_SEAT_LOCK
                && booking.getStatus() != BookingStatus.AWAITING_PAYMENT) {
            log.info("Ignoring FAILED transition for booking {} already in state {}", bookingId, booking.getStatus());
            return;
        }

        boolean wasAwaitingPayment = booking.getStatus() == BookingStatus.AWAITING_PAYMENT;
        booking.setStatus(BookingStatus.FAILED);
        booking.setFailureReason(truncateReason(reason));
        Booking saved = bookingRepository.save(booking);

        // Once AWAITING_PAYMENT was reached, BookingCreatedEvent may already be visible to Payment Service,
        // so always emit BookingCancelledEvent and schedule SEAT_RELEASE.
        if (emitCancellationEvent || wasAwaitingPayment) {
            enqueueCancellationEvent(saved, reason, correlationId);
            enqueueOrReopenSeatRelease(saved.getId(), reason, currentMillis());
        }
    }

    @Transactional
    public CancelResult cancelBooking(
            UUID bookingId,
            UUID actorUserId,
            boolean isAdmin,
            String reason,
            String correlationId
    ) {
        Booking booking = bookingRepository.findForUpdateById(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Booking not found: " + bookingId));

        if (!isAdmin && !booking.getUserId().equals(actorUserId)) {
            throw new ForbiddenException("You do not have permission to cancel this booking");
        }

        if (booking.getStatus() == BookingStatus.CANCELLED) {
            return new CancelResult(
                    new CancelResult.BookingResponseWrapper(bookingMapper.toBookingResponse(booking)),
                    false
            );
        }
        if (booking.getStatus() == BookingStatus.CONFIRMING_PAYMENT) {
            throw new ConflictException(
                    "PAYMENT_CONFIRMATION_IN_PROGRESS",
                    "Payment confirmation is currently in progress; cancellation is blocked until confirmation completes"
            );
        }
        if (booking.getStatus() == BookingStatus.CONFIRMED) {
            throw new ConflictException(
                    "BOOKING_ALREADY_CONFIRMED",
                    "Confirmed bookings cannot be cancelled without a refund compensation workflow"
            );
        }
        if (booking.getStatus() == BookingStatus.FAILED || booking.getStatus() == BookingStatus.EXPIRED) {
            throw new ConflictException(
                    "INVALID_BOOKING_STATE",
                    "Cannot cancel a booking in status: " + booking.getStatus()
            );
        }

        Instant now = currentMillis();
        String effectiveReason = (reason != null && !reason.isBlank()) ? reason.trim() : "Cancelled by user";
        booking.setStatus(BookingStatus.CANCELLED);
        booking.setCancelledAt(now);
        booking.setFailureReason(truncateReason(effectiveReason));

        Booking saved = bookingRepository.save(booking);
        enqueueCancellationEvent(saved, effectiveReason, correlationId);
        enqueueOrReopenSeatRelease(saved.getId(), effectiveReason, now);

        return new CancelResult(
                new CancelResult.BookingResponseWrapper(bookingMapper.toBookingResponse(saved)),
                true
        );
    }

    /**
     * Reopens or creates a durable SEAT_RELEASE task when a late reservation completed
     * after the booking had already been cancelled or expired.
     */
    @Transactional
    public void scheduleCompensatingRelease(UUID bookingId, String reason) {
        Booking booking = bookingRepository.findById(bookingId).orElse(null);
        if (booking == null) {
            log.warn("Skipping compensating release for missing booking {}", bookingId);
            return;
        }
        if (booking.getStatus() == BookingStatus.CONFIRMED) {
            log.warn("Refusing to schedule SEAT_RELEASE for CONFIRMED booking {}", bookingId);
            return;
        }
        if (booking.getStatus() != BookingStatus.CANCELLED
                && booking.getStatus() != BookingStatus.EXPIRED
                && booking.getStatus() != BookingStatus.FAILED) {
            log.info("Skipping compensating release for booking {} in status {}", bookingId, booking.getStatus());
            return;
        }
        enqueueOrReopenSeatRelease(bookingId, reason, currentMillis());
    }

    @Transactional
    public boolean expireIfEligible(UUID bookingId, String correlationId) {
        Booking booking = bookingRepository.findForUpdateById(bookingId).orElse(null);
        if (booking == null) {
            return false;
        }
        return expireBookingEntity(booking, correlationId, currentMillis());
    }

    /**
     * Claims a bounded batch of overdue bookings using FOR UPDATE SKIP LOCKED and atomically
     * persists EXPIRED status, expiredAt, BookingExpiredEvent outbox, and SEAT_RELEASE recovery tasks.
     */
    @Transactional
    public List<UUID> expireOverdueBatch(int batchSize) {
        Instant now = currentMillis();
        List<Booking> claimed = bookingRepository.claimOverdueBookings(now, Math.max(batchSize, 1));
        List<UUID> expiredIds = new ArrayList<>(claimed.size());
        for (Booking booking : claimed) {
            if (expireBookingEntity(booking, booking.getId().toString(), now)) {
                expiredIds.add(booking.getId());
            }
        }
        return expiredIds;
    }

    @Transactional
    public Optional<ClaimedRecoveryTask> claimSingleSeatReleaseTask(UUID bookingId, long leaseDurationMs) {
        Booking booking = bookingRepository.findById(bookingId).orElse(null);
        BookingRecoveryTask task = recoveryTaskRepository
                .findByBookingIdAndTaskType(bookingId, RecoveryTaskType.SEAT_RELEASE)
                .orElse(null);
        if (task == null) {
            return Optional.empty();
        }

        Instant now = currentMillis();
        if (booking == null || booking.getStatus() == BookingStatus.CONFIRMED) {
            if (task.getStatus() != RecoveryTaskStatus.SUCCEEDED) {
                task.setStatus(RecoveryTaskStatus.SUCCEEDED);
                task.setLockedUntil(null);
                task.setLastAttemptAt(now);
                task.setLastError("Skipped release: booking is CONFIRMED");
                recoveryTaskRepository.saveAndFlush(task);
            }
            return Optional.empty();
        }

        if (task.getStatus() != RecoveryTaskStatus.PENDING) {
            return Optional.empty();
        }

        Instant leaseUntil = now.plusMillis(leaseDurationMs);
        task.setStatus(RecoveryTaskStatus.PROCESSING);
        task.setLockedUntil(leaseUntil);
        BookingRecoveryTask saved = recoveryTaskRepository.saveAndFlush(task);
        return Optional.of(toClaimedTask(saved, leaseUntil));
    }

    @Transactional
    public RecoveryClaimBatch claimDueRecoveryTasks(int batchSize, long leaseDurationMs) {
        return claimDueRecoveryTasksByType(RecoveryTaskType.SEAT_RELEASE, batchSize, leaseDurationMs);
    }

    @Transactional
    public RecoveryClaimBatch claimDuePaymentTasks(RecoveryTaskType taskType, int batchSize, long leaseDurationMs) {
        if (taskType != RecoveryTaskType.PAYMENT_CONFIRM
                && taskType != RecoveryTaskType.PAYMENT_RECONCILE
                && taskType != RecoveryTaskType.PAYMENT_REFUND) {
            throw new IllegalArgumentException("Unsupported payment recovery task type: " + taskType);
        }
        return claimDueRecoveryTasksByType(taskType, batchSize, leaseDurationMs);
    }

    @Transactional
    public Optional<ClaimedRecoveryTask> claimSinglePaymentRefundTask(UUID bookingId, long leaseDurationMs) {
        BookingRecoveryTask task = recoveryTaskRepository
                .findByBookingIdAndTaskType(bookingId, RecoveryTaskType.PAYMENT_REFUND)
                .orElse(null);
        if (task == null || task.getStatus() != RecoveryTaskStatus.PENDING) {
            return Optional.empty();
        }
        Instant now = currentMillis();
        Instant leaseUntil = now.plusMillis(leaseDurationMs);
        task.setStatus(RecoveryTaskStatus.PROCESSING);
        task.setLockedUntil(leaseUntil);
        BookingRecoveryTask saved = recoveryTaskRepository.saveAndFlush(task);
        return Optional.of(toClaimedTask(saved, leaseUntil));
    }

    private RecoveryClaimBatch claimDueRecoveryTasksByType(RecoveryTaskType taskType, int batchSize, long leaseDurationMs) {
        Instant now = currentMillis();
        int expiredFailed = recoveryTaskRepository.failExpiredLeasesAtMaxRetries(taskType, now);
        if (taskType == RecoveryTaskType.PAYMENT_CONFIRM && expiredFailed > 0) {
            enqueueReconcileForExhaustedConfirmTasks(now);
        }
        int requeued = recoveryTaskRepository.requeueExpiredLeases(taskType, now);

        List<BookingRecoveryTask> due = recoveryTaskRepository.claimDuePendingBatch(
                taskType.name(),
                now,
                Math.max(batchSize, 1)
        );
        if (due.isEmpty()) {
            return new RecoveryClaimBatch(List.of(), expiredFailed, requeued);
        }

        Instant leaseUntil = now.plusMillis(leaseDurationMs);
        List<ClaimedRecoveryTask> claimed = new ArrayList<>(due.size());
        for (BookingRecoveryTask task : due) {
            Booking booking = bookingRepository.findById(task.getBookingId()).orElse(null);
            if (taskType == RecoveryTaskType.SEAT_RELEASE
                    && (booking == null || booking.getStatus() == BookingStatus.CONFIRMED || booking.getStatus() == BookingStatus.CONFIRMING_PAYMENT)) {
                task.setStatus(RecoveryTaskStatus.SUCCEEDED);
                task.setLockedUntil(null);
                task.setLastAttemptAt(now);
                task.setLastError("Skipped release: booking is " + (booking != null ? booking.getStatus() : "MISSING"));
                recoveryTaskRepository.saveAndFlush(task);
                continue;
            }
            if (taskType == RecoveryTaskType.PAYMENT_CONFIRM
                    && (booking == null || booking.getStatus() == BookingStatus.CONFIRMED)) {
                if (booking != null && task.getSourceEventId() != null) {
                    processedEventRepository.insertIfAbsent(
                            task.getSourceEventId(),
                            task.getSourceEventType() != null ? task.getSourceEventType() : "PaymentSuccessEvent",
                            booking.getId(),
                            now
                    );
                }
                task.setStatus(RecoveryTaskStatus.SUCCEEDED);
                task.setLockedUntil(null);
                task.setLastAttemptAt(now);
                task.setLastError(null);
                recoveryTaskRepository.saveAndFlush(task);
                continue;
            }
            if (taskType == RecoveryTaskType.PAYMENT_REFUND
                    && (booking == null || booking.getStatus() == BookingStatus.CONFIRMED)) {
                task.setStatus(RecoveryTaskStatus.SUCCEEDED);
                task.setLockedUntil(null);
                task.setLastAttemptAt(now);
                task.setLastError("Skipped refund: booking is " + (booking != null ? booking.getStatus() : "MISSING"));
                recoveryTaskRepository.saveAndFlush(task);
                continue;
            }
            task.setStatus(RecoveryTaskStatus.PROCESSING);
            task.setLockedUntil(leaseUntil);
            BookingRecoveryTask saved = recoveryTaskRepository.saveAndFlush(task);
            claimed.add(toClaimedTask(saved, leaseUntil));
        }
        return new RecoveryClaimBatch(claimed, expiredFailed, requeued);
    }

    /**
     * Discovers stale PENDING_SEAT_LOCK bookings using SKIP LOCKED and idempotently inserts
     * durable STALE_LOCK_RECONCILE tasks under uk_recovery_booking_task.
     */
    @Transactional
    public int discoverStalePendingLockBookings(long staleThresholdMs, int discoveryBatchSize, int maxRetries) {
        Instant now = currentMillis();
        Instant staleBefore = now.minusMillis(Math.max(staleThresholdMs, 0L));
        List<Booking> staleBookings = bookingRepository.claimStalePendingLockBookings(
                staleBefore,
                Math.max(discoveryBatchSize, 1)
        );
        int effectiveMaxRetries = Math.max(maxRetries, 1);
        boolean usePostgresOnConflict = isPostgresDatabase();
        int inserted = 0;
        for (Booking booking : staleBookings) {
            if (usePostgresOnConflict) {
                inserted += recoveryTaskRepository.insertTaskIfAbsent(
                        UUID.randomUUID(),
                        booking.getId(),
                        RecoveryTaskType.STALE_LOCK_RECONCILE.name(),
                        "reconcile-" + booking.getId(),
                        "Booking remained in PENDING_SEAT_LOCK beyond stale threshold",
                        RecoveryTaskStatus.PENDING.name(),
                        effectiveMaxRetries,
                        now
                );
            } else if (recoveryTaskRepository
                    .findByBookingIdAndTaskType(booking.getId(), RecoveryTaskType.STALE_LOCK_RECONCILE)
                    .isEmpty()) {
                recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                        .bookingId(booking.getId())
                        .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                        .idempotencyKey("reconcile-" + booking.getId())
                        .reason("Booking remained in PENDING_SEAT_LOCK beyond stale threshold")
                        .status(RecoveryTaskStatus.PENDING)
                        .maxRetries(effectiveMaxRetries)
                        .nextAttemptAt(now)
                        .build());
                inserted++;
            }
        }
        return inserted;
    }

    private void acquireUserQuotaLock(UUID userId) {
        if (!isPostgresDatabase() || entityManager == null) {
            return;
        }
        long lockKey = userId.getMostSignificantBits() ^ userId.getLeastSignificantBits();
        entityManager.createNativeQuery("SELECT 1 FROM (SELECT pg_advisory_xact_lock(:lockKey)) AS q")
                .setParameter("lockKey", lockKey)
                .getSingleResult();
    }

    private boolean isPostgresDatabase() {
        Boolean cached = postgresDatabase;
        if (cached != null) {
            return cached;
        }
        boolean isPg = false;
        DataSource dataSource = dataSourceProvider != null ? dataSourceProvider.getIfAvailable() : null;
        if (dataSource != null) {
            try (Connection connection = dataSource.getConnection()) {
                String productName = connection.getMetaData().getDatabaseProductName();
                isPg = productName != null && productName.toLowerCase(Locale.ROOT).contains("postgres");
            } catch (SQLException ex) {
                log.debug("Could not inspect database product metadata: {}", ex.getMessage());
            }
        }
        postgresDatabase = isPg;
        return isPg;
    }

    /**
     * TX1: Recovers expired STALE_LOCK_RECONCILE leases and claims due reconciliation tasks with SKIP LOCKED,
     * loading booking, outbox, and processed-event evidence before leasing.
     */
    @Transactional
    public ReconciliationClaimBatch claimDueReconciliationTasks(int batchSize, long leaseDurationMs) {
        Instant now = currentMillis();
        int expiredFailed = recoveryTaskRepository.failExpiredLeasesAtMaxRetries(
                RecoveryTaskType.STALE_LOCK_RECONCILE,
                now
        );
        int requeued = recoveryTaskRepository.requeueExpiredLeases(RecoveryTaskType.STALE_LOCK_RECONCILE, now);

        List<BookingRecoveryTask> due = recoveryTaskRepository.claimDuePendingBatch(
                RecoveryTaskType.STALE_LOCK_RECONCILE.name(),
                now,
                Math.max(batchSize, 1)
        );
        if (due.isEmpty()) {
            return new ReconciliationClaimBatch(List.of(), expiredFailed, requeued, List.of());
        }

        Instant leaseUntil = now.plusMillis(leaseDurationMs);
        List<ClaimedReconciliationTask> claimed = new ArrayList<>(due.size());
        List<UUID> releaseTriggeredBookingIds = new ArrayList<>();
        for (BookingRecoveryTask task : due) {
            Booking booking = bookingRepository.findById(task.getBookingId()).orElse(null);
            if (booking == null || booking.getStatus() != BookingStatus.PENDING_SEAT_LOCK) {
                if (booking != null && ensureTerminalCompensationIfSeatsReserved(booking, now)) {
                    releaseTriggeredBookingIds.add(booking.getId());
                }
                task.setStatus(RecoveryTaskStatus.SUCCEEDED);
                task.setLockedUntil(null);
                task.setLastAttemptAt(now);
                task.setLastError(null);
                recoveryTaskRepository.saveAndFlush(task);
                continue;
            }

            boolean outboxPresent = false;
            OutboxStatus outboxStatus = null;
            int outboxRetryCount = 0;
            Instant outboxPublishedAt = null;

            if (booking.getReservationMode() == ReservationMode.ASYNC_EVENT) {
                Optional<OutboxEvent> outboxOpt = outboxEventRepository
                        .findTopByAggregateTypeAndAggregateIdAndEventTypeOrderByCreatedAtDesc(
                                "Booking",
                                booking.getId().toString(),
                                "SeatReservationRequestedEvent"
                        );
                if (outboxOpt.isPresent()) {
                    OutboxEvent outbox = outboxOpt.get();
                    outboxPresent = true;
                    outboxStatus = outbox.getStatus();
                    outboxRetryCount = outbox.getRetryCount();
                    outboxPublishedAt = outbox.getPublishedAt();
                }
            }
            List<String> processedEventTypes = processedEventRepository
                    .findByBookingIdOrderByProcessedAtAsc(booking.getId())
                    .stream()
                    .map(ProcessedEvent::getEventType)
                    .distinct()
                    .toList();

            task.setStatus(RecoveryTaskStatus.PROCESSING);
            task.setLockedUntil(leaseUntil);
            BookingRecoveryTask saved = recoveryTaskRepository.saveAndFlush(task);

            claimed.add(new ClaimedReconciliationTask(
                    saved.getId(),
                    booking.getId(),
                    saved.getIdempotencyKey(),
                    booking.getReservationMode(),
                    booking.getStatus(),
                    booking.getCreatedAt(),
                    booking.getExpiresAt(),
                    outboxPresent,
                    outboxStatus,
                    outboxRetryCount,
                    outboxPublishedAt,
                    processedEventTypes,
                    saved.getRetryCount(),
                    saved.getMaxRetries(),
                    leaseUntil
            ));
        }
        return new ReconciliationClaimBatch(claimed, expiredFailed, requeued, List.copyOf(releaseTriggeredBookingIds));
    }

    /**
     * TX2: Enforces lease ownership FIRST via conditional task update (rolling back immediately if 0 rows match),
     * re-reads the current Booking state, and atomically applies booking/outbox/compensation changes.
     */
    @Transactional
    public ReconciliationTxResult applyReconciliationOutcome(
            ClaimedReconciliationTask task,
            ReconciliationAction action,
            Instant lockExpiresAt,
            String reasonOrError,
            String outcomeTag,
            long initialBackoffMs,
            long maxBackoffMs
    ) {
        Instant now = currentMillis();
        int nextAttemptCount = task.retryCount() + 1;
        boolean exhausted = nextAttemptCount >= task.maxRetries();
        RecoveryTaskStatus plannedRetryStatus = exhausted ? RecoveryTaskStatus.FAILED : RecoveryTaskStatus.PENDING;
        Instant plannedNextAttemptAt = exhausted
                ? now
                : now.plusMillis(computeExponentialBackoffMs(nextAttemptCount - 1, initialBackoffMs, maxBackoffMs));

        int updated;
        RecoveryTaskStatus appliedTaskStatus;
        if (action == ReconciliationAction.WAIT_ASYNC) {
            plannedNextAttemptAt = computeWaitNextAttemptAt(
                    task.bookingCreatedAt(),
                    task.bookingExpiresAt(),
                    now,
                    initialBackoffMs,
                    maxBackoffMs
            );
            updated = recoveryTaskRepository.markAttemptFailedIfProcessingOwned(
                    task.taskId(),
                    task.lockedUntil(),
                    RecoveryTaskStatus.PENDING,
                    task.retryCount(),
                    plannedNextAttemptAt,
                    now,
                    truncateError(reasonOrError)
            );
            appliedTaskStatus = RecoveryTaskStatus.PENDING;
        } else if (action == ReconciliationAction.RETRY_BACKOFF) {
            updated = recoveryTaskRepository.markAttemptFailedIfProcessingOwned(
                    task.taskId(),
                    task.lockedUntil(),
                    plannedRetryStatus,
                    nextAttemptCount,
                    plannedNextAttemptAt,
                    now,
                    truncateError(reasonOrError)
            );
            appliedTaskStatus = plannedRetryStatus;
        } else if (action == ReconciliationAction.PERMANENT_ANOMALY) {
            updated = recoveryTaskRepository.markAttemptFailedIfProcessingOwned(
                    task.taskId(),
                    task.lockedUntil(),
                    RecoveryTaskStatus.FAILED,
                    nextAttemptCount,
                    now,
                    now,
                    truncateError(reasonOrError)
            );
            appliedTaskStatus = RecoveryTaskStatus.FAILED;
        } else {
            updated = recoveryTaskRepository.markSucceededIfProcessingOwned(
                    task.taskId(),
                    task.lockedUntil(),
                    now
            );
            appliedTaskStatus = RecoveryTaskStatus.SUCCEEDED;
        }

        if (updated == 0) {
            throw new LeaseLostException("Lost lease ownership on STALE_LOCK_RECONCILE task " + task.taskId());
        }

        Booking booking = bookingRepository.findWithSeatsById(task.bookingId()).orElse(null);
        if (booking == null) {
            return new ReconciliationTxResult(outcomeTag, appliedTaskStatus, false, plannedNextAttemptAt);
        }

        if (booking.getStatus() == BookingStatus.CONFIRMED) {
            markTaskSucceededDirect(task.taskId(), now);
            return new ReconciliationTxResult("ALREADY_CONFIRMED", RecoveryTaskStatus.SUCCEEDED, false, now);
        }
        if (booking.getStatus() == BookingStatus.CONFIRMING_PAYMENT) {
            markTaskSucceededDirect(task.taskId(), now);
            return new ReconciliationTxResult("PAYMENT_CONFIRMING", RecoveryTaskStatus.SUCCEEDED, false, now);
        }
        if (booking.getStatus() == BookingStatus.AWAITING_PAYMENT) {
            markTaskSucceededDirect(task.taskId(), now);
            return new ReconciliationTxResult("ALREADY_AWAITING_PAYMENT", RecoveryTaskStatus.SUCCEEDED, false, now);
        }
        if (booking.getStatus() != BookingStatus.PENDING_SEAT_LOCK) {
            if (action == ReconciliationAction.PROMOTE_AWAITING_PAYMENT) {
                enqueueOrReopenSeatRelease(
                        booking.getId(),
                        "Compensating release after reconciliation found active reservation for " + booking.getStatus() + " booking",
                        now
                );
                markTaskSucceededDirect(task.taskId(), now);
                return new ReconciliationTxResult("COMPENSATED_LATE_LOCK", RecoveryTaskStatus.SUCCEEDED, true, now);
            }
            boolean compensated = ensureTerminalCompensationIfSeatsReserved(booking, now);
            markTaskSucceededDirect(task.taskId(), now);
            return new ReconciliationTxResult(
                    compensated ? "COMPENSATED_LATE_LOCK" : "ALREADY_TERMINAL",
                    RecoveryTaskStatus.SUCCEEDED,
                    compensated,
                    now
            );
        }

        // Booking is still PENDING_SEAT_LOCK
        if (action == ReconciliationAction.PERMANENT_ANOMALY) {
            return new ReconciliationTxResult("CONFIRMED_ANOMALY", RecoveryTaskStatus.FAILED, false, now);
        }

        if (!booking.getExpiresAt().isAfter(now)) {
            expireBookingEntity(booking, task.bookingId().toString(), now);
            markTaskSucceededDirect(task.taskId(), now);
            return new ReconciliationTxResult("EXPIRED", RecoveryTaskStatus.SUCCEEDED, true, now);
        }

        return switch (action) {
            case PROMOTE_AWAITING_PAYMENT -> {
                AwaitingPaymentResult promoted = markAwaitingPayment(
                        booking.getId(),
                        lockExpiresAt,
                        task.bookingId().toString()
                );
                String tag = promoted.compensationScheduled() ? "EXPIRED" : "PROMOTED_AWAITING_PAYMENT";
                yield new ReconciliationTxResult(tag, RecoveryTaskStatus.SUCCEEDED, promoted.compensationScheduled(), now);
            }
            case MARK_EXPIRED -> {
                markExpiredWithoutRelease(booking, reasonOrError, task.bookingId().toString(), now);
                yield new ReconciliationTxResult("EXPIRED", RecoveryTaskStatus.SUCCEEDED, false, now);
            }
            case MARK_FAILED -> {
                markReservationFailed(booking.getId(), reasonOrError, false, task.bookingId().toString());
                yield new ReconciliationTxResult(outcomeTag, RecoveryTaskStatus.SUCCEEDED, false, now);
            }
            case COMPLETE_ONLY -> {
                // Invariant: a pending, unexpired booking must never lose its active reconciliation task via COMPLETE_ONLY
                Instant deferUntil = computeWaitNextAttemptAt(
                        booking.getCreatedAt(),
                        booking.getExpiresAt(),
                        now,
                        initialBackoffMs,
                        maxBackoffMs
                );
                markTaskDeferredPending(
                        task.taskId(),
                        deferUntil,
                        now,
                        "Deferred COMPLETE_ONLY: booking remains PENDING_SEAT_LOCK"
                );
                yield new ReconciliationTxResult("DEFERRED_STILL_PENDING", RecoveryTaskStatus.PENDING, false, deferUntil);
            }
            case WAIT_ASYNC -> {
                Instant clampedNext = booking.getExpiresAt().isBefore(plannedNextAttemptAt)
                        ? booking.getExpiresAt().truncatedTo(ChronoUnit.MILLIS)
                        : plannedNextAttemptAt;
                if (!clampedNext.equals(plannedNextAttemptAt)) {
                    markTaskDeferredPending(task.taskId(), clampedNext, now, truncateError(reasonOrError));
                }
                yield new ReconciliationTxResult(outcomeTag, RecoveryTaskStatus.PENDING, false, clampedNext);
            }
            case RETRY_BACKOFF -> {
                String tag = appliedTaskStatus == RecoveryTaskStatus.FAILED ? "RETRIES_EXHAUSTED" : outcomeTag;
                yield new ReconciliationTxResult(tag, appliedTaskStatus, false, plannedNextAttemptAt);
            }
            case PERMANENT_ANOMALY -> new ReconciliationTxResult("CONFIRMED_ANOMALY", RecoveryTaskStatus.FAILED, false, now);
        };
    }

    private boolean ensureTerminalCompensationIfSeatsReserved(Booking booking, Instant now) {
        if (booking.getStatus() != BookingStatus.CANCELLED
                && booking.getStatus() != BookingStatus.EXPIRED
                && booking.getStatus() != BookingStatus.FAILED) {
            return false;
        }
        Optional<Instant> latestReservedAt = processedEventRepository
                .findByBookingIdOrderByProcessedAtAsc(booking.getId())
                .stream()
                .filter(event -> "SeatsReservedEvent".equals(event.getEventType()))
                .map(ProcessedEvent::getProcessedAt)
                .max(Comparator.naturalOrder());
        if (latestReservedAt.isEmpty()) {
            return false;
        }

        Optional<BookingRecoveryTask> releaseOpt =
                recoveryTaskRepository.findByBookingIdAndTaskType(booking.getId(), RecoveryTaskType.SEAT_RELEASE);
        if (releaseOpt.isEmpty()) {
            enqueueOrReopenSeatRelease(
                    booking.getId(),
                    "Compensating release for processed SeatsReservedEvent on terminal " + booking.getStatus() + " booking",
                    now
            );
            return true;
        }

        BookingRecoveryTask existing = releaseOpt.get();
        if (existing.getStatus() == RecoveryTaskStatus.PENDING
                || existing.getStatus() == RecoveryTaskStatus.PROCESSING) {
            return false;
        }
        Instant handledAt = existing.getLastAttemptAt() != null
                ? existing.getLastAttemptAt()
                : existing.getUpdatedAt();
        if (handledAt == null || handledAt.isBefore(latestReservedAt.get())) {
            enqueueOrReopenSeatRelease(
                    booking.getId(),
                    "Reopened compensating release for late processed SeatsReservedEvent on " + booking.getStatus() + " booking",
                    now
            );
            return true;
        }
        return false;
    }

    private Instant computeWaitNextAttemptAt(
            Instant bookingCreatedAt,
            Instant bookingExpiresAt,
            Instant now,
            long initialBackoffMs,
            long maxBackoffMs
    ) {
        long safeInitial = Math.max(initialBackoffMs, 1000L);
        long safeMax = Math.max(maxBackoffMs, safeInitial);
        long elapsedMs = bookingCreatedAt != null ? Math.max(0L, now.toEpochMilli() - bookingCreatedAt.toEpochMilli()) : 0L;
        long delayMs;
        if (elapsedMs < 30_000L) {
            delayMs = safeInitial;
        } else if (elapsedMs < 90_000L) {
            delayMs = Math.min(safeMax, safeInitial * 2L);
        } else if (elapsedMs < 180_000L) {
            delayMs = Math.min(safeMax, safeInitial * 4L);
        } else {
            delayMs = Math.min(safeMax, safeInitial * 6L);
        }
        Instant candidate = now.plusMillis(delayMs);
        if (bookingExpiresAt != null) {
            Instant expiryMillis = bookingExpiresAt.truncatedTo(ChronoUnit.MILLIS);
            if (expiryMillis.isAfter(now) && candidate.isAfter(expiryMillis)) {
                return expiryMillis;
            }
        }
        return candidate;
    }

    private void markTaskDeferredPending(UUID taskId, Instant nextAttemptAt, Instant now, String reason) {
        recoveryTaskRepository.findById(taskId).ifPresent(task -> {
            task.setStatus(RecoveryTaskStatus.PENDING);
            task.setLockedUntil(null);
            task.setNextAttemptAt(nextAttemptAt);
            task.setLastAttemptAt(now);
            task.setLastError(reason);
            recoveryTaskRepository.saveAndFlush(task);
        });
    }

    private void markTaskSucceededDirect(UUID taskId, Instant now) {
        recoveryTaskRepository.findById(taskId).ifPresent(task -> {
            if (task.getStatus() != RecoveryTaskStatus.SUCCEEDED) {
                task.setStatus(RecoveryTaskStatus.SUCCEEDED);
                task.setLockedUntil(null);
                task.setLastAttemptAt(now);
                task.setLastError(null);
                recoveryTaskRepository.saveAndFlush(task);
            }
        });
    }

    private void markExpiredWithoutRelease(Booking booking, String reason, String correlationId, Instant now) {
        if (booking.getStatus() != BookingStatus.PENDING_SEAT_LOCK
                && booking.getStatus() != BookingStatus.AWAITING_PAYMENT) {
            return;
        }
        booking.setStatus(BookingStatus.EXPIRED);
        booking.setExpiredAt(now);
        booking.setFailureReason(truncateReason(
                reason != null && !reason.isBlank() ? reason : "Seat reservation expired in Inventory"
        ));
        Booking saved = bookingRepository.save(booking);

        BookingExpiredEvent expiredEvent = new BookingExpiredEvent(
                saved.getId(),
                saved.getBookingReference(),
                saved.getUserId(),
                saved.getUserEmail(),
                saved.getShowId(),
                now
        );
        outboxWriter.enqueue(
                "Booking",
                saved.getId().toString(),
                "BookingExpiredEvent",
                KafkaTopics.BOOKING_EXPIRED,
                correlationId,
                expiredEvent
        );
    }

    @Transactional
    public boolean markRecoverySucceeded(UUID taskId, Instant expectedLockedUntil) {
        return recoveryTaskRepository.markSucceededIfProcessingOwned(
                taskId,
                expectedLockedUntil,
                currentMillis()
        ) > 0;
    }

    @Transactional
    public boolean markRecoveryPermanentFailure(
            UUID taskId,
            Instant expectedLockedUntil,
            int currentRetryCount,
            String errorMessage
    ) {
        Instant now = currentMillis();
        return recoveryTaskRepository.markAttemptFailedIfProcessingOwned(
                taskId,
                expectedLockedUntil,
                RecoveryTaskStatus.FAILED,
                currentRetryCount + 1,
                now,
                now,
                truncateError(errorMessage)
        ) > 0;
    }

    @Transactional
    public RecoveryAttemptOutcome markRecoveryRetryOrExhausted(
            ClaimedRecoveryTask task,
            long initialBackoffMs,
            long maxBackoffMs,
            String errorMessage
    ) {
        Instant now = currentMillis();
        int attempts = task.retryCount() + 1;
        boolean exhausted = attempts >= task.maxRetries();
        RecoveryTaskStatus nextStatus = exhausted ? RecoveryTaskStatus.FAILED : RecoveryTaskStatus.PENDING;
        Instant nextAttemptAt = exhausted
                ? now
                : now.plusMillis(computeExponentialBackoffMs(attempts - 1, initialBackoffMs, maxBackoffMs));

        int updated = recoveryTaskRepository.markAttemptFailedIfProcessingOwned(
                task.id(),
                task.lockedUntil(),
                nextStatus,
                attempts,
                nextAttemptAt,
                now,
                truncateError(errorMessage)
        );
        return new RecoveryAttemptOutcome(updated > 0, nextStatus, attempts, nextAttemptAt);
    }

    private boolean expireBookingEntity(Booking booking, String correlationId, Instant now) {
        if (booking.getStatus() != BookingStatus.PENDING_SEAT_LOCK
                && booking.getStatus() != BookingStatus.AWAITING_PAYMENT) {
            return false;
        }

        booking.setStatus(BookingStatus.EXPIRED);
        booking.setExpiredAt(now);
        booking.setFailureReason("Seat reservation window expired");
        Booking saved = bookingRepository.save(booking);

        BookingExpiredEvent expiredEvent = new BookingExpiredEvent(
                saved.getId(),
                saved.getBookingReference(),
                saved.getUserId(),
                saved.getUserEmail(),
                saved.getShowId(),
                now
        );

        outboxWriter.enqueue(
                "Booking",
                saved.getId().toString(),
                "BookingExpiredEvent",
                KafkaTopics.BOOKING_EXPIRED,
                correlationId,
                expiredEvent
        );
        enqueueOrReopenSeatRelease(saved.getId(), "Seat reservation window expired", now);
        return true;
    }

    private void enqueueOrReopenSeatRelease(UUID bookingId, String reason, Instant now) {
        String normalizedReason = truncateReason(reason != null && !reason.isBlank() ? reason : "Seat release requested");
        Optional<BookingRecoveryTask> existingOpt =
                recoveryTaskRepository.findByBookingIdAndTaskType(bookingId, RecoveryTaskType.SEAT_RELEASE);
        if (existingOpt.isEmpty()) {
            recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                    .bookingId(bookingId)
                    .taskType(RecoveryTaskType.SEAT_RELEASE)
                    .idempotencyKey("release-" + bookingId)
                    .reason(normalizedReason)
                    .status(RecoveryTaskStatus.PENDING)
                    .retryCount(0)
                    .maxRetries(Math.max(defaultRecoveryMaxRetries, 1))
                    .nextAttemptAt(now)
                    .build());
            return;
        }

        BookingRecoveryTask existing = existingOpt.get();
        if (existing.getStatus() == RecoveryTaskStatus.PENDING) {
            existing.setReason(normalizedReason);
            if (existing.getNextAttemptAt().isAfter(now)) {
                existing.setNextAttemptAt(now);
            }
            recoveryTaskRepository.saveAndFlush(existing);
            return;
        }

        // Reopen from SUCCEEDED, FAILED, or PROCESSING (invalidating any in-flight lease via lockedUntil = null)
        existing.setStatus(RecoveryTaskStatus.PENDING);
        existing.setReason(normalizedReason);
        existing.setRetryCount(0);
        existing.setNextAttemptAt(now);
        existing.setLockedUntil(null);
        existing.setLastError(null);
        recoveryTaskRepository.saveAndFlush(existing);
    }

    private ClaimedRecoveryTask toClaimedTask(BookingRecoveryTask task, Instant leaseUntil) {
        return new ClaimedRecoveryTask(
                task.getId(),
                task.getBookingId(),
                task.getTaskType(),
                task.getIdempotencyKey(),
                task.getReason(),
                task.getRetryCount(),
                task.getMaxRetries(),
                leaseUntil,
                task.getSourceEventId(),
                task.getSourceEventType(),
                task.getTransactionReference()
        );
    }

    private void enqueueCancellationEvent(Booking booking, String reason, String correlationId) {
        List<String> seatNumbers = booking.getSeats().stream().map(BookingSeat::getSeatNumber).toList();
        BookingCancelledEvent cancelledEvent = new BookingCancelledEvent(
                booking.getId(),
                booking.getBookingReference(),
                booking.getUserId(),
                booking.getUserEmail(),
                booking.getShowId(),
                seatNumbers,
                truncateReason(reason),
                booking.getCancelledAt() != null ? booking.getCancelledAt() : currentMillis()
        );

        outboxWriter.enqueue(
                "Booking",
                booking.getId().toString(),
                "BookingCancelledEvent",
                KafkaTopics.BOOKING_CANCELLED,
                correlationId,
                cancelledEvent
        );
    }

    /**
     * TX1 of PaymentSuccessEvent handling: serializes under PostgreSQL row lock against cancellation and expiration,
     * transitions active bookings to CONFIRMING_PAYMENT, and leases a durable PAYMENT_CONFIRM task (or records a
     * durable PAYMENT_RECONCILE task when a booking is already terminal). Never holds DB locks across HTTP calls.
     */
    @Transactional
    public PaymentConfirmBeginResult beginPaymentConfirmation(
            UUID eventId,
            String eventType,
            PaymentSuccessEvent payload,
            long leaseDurationMs
    ) {
        Instant now = currentMillis();
        String effectiveType = (eventType != null && !eventType.isBlank()) ? eventType : "PaymentSuccessEvent";
        Booking booking = bookingRepository.findForUpdateById(payload.bookingId()).orElse(null);
        if (booking == null) {
            log.warn("Booking {} not found for PaymentSuccessEvent {}; skipping", payload.bookingId(), eventId);
            processedEventRepository.insertIfAbsent(eventId, effectiveType, payload.bookingId(), now);
            return new PaymentConfirmBeginResult(PaymentConfirmBeginAction.NOT_FOUND, null, null);
        }

        if (processedEventRepository.existsByEventId(eventId)) {
            return new PaymentConfirmBeginResult(PaymentConfirmBeginAction.ALREADY_PROCESSED, null, booking.getStatus());
        }

        String txRef = normalizeTxRef(payload.transactionReference());
        Instant leaseUntil = now.plusMillis(leaseDurationMs);

        if (booking.getStatus() == BookingStatus.CONFIRMED) {
            processedEventRepository.insertIfAbsent(eventId, effectiveType, booking.getId(), now);
            recoveryTaskRepository.findByBookingIdAndTaskType(booking.getId(), RecoveryTaskType.PAYMENT_CONFIRM)
                    .ifPresent(existing -> markTaskSucceededDirect(existing.getId(), now));
            return new PaymentConfirmBeginResult(PaymentConfirmBeginAction.ALREADY_PROCESSED, null, BookingStatus.CONFIRMED);
        }

        if (booking.getStatus() == BookingStatus.CANCELLED
                || booking.getStatus() == BookingStatus.EXPIRED
                || booking.getStatus() == BookingStatus.FAILED) {
            processedEventRepository.insertIfAbsent(eventId, effectiveType, booking.getId(), now);
            BookingRecoveryTask reconcileTask = upsertClaimedPaymentTask(
                    booking.getId(),
                    RecoveryTaskType.PAYMENT_RECONCILE,
                    "pay-reconcile-" + booking.getId(),
                    "Payment " + txRef + " received after booking entered " + booking.getStatus(),
                    eventId,
                    effectiveType,
                    txRef,
                    leaseUntil,
                    now
            );
            return new PaymentConfirmBeginResult(
                    PaymentConfirmBeginAction.MISMATCH_RECONCILE,
                    toClaimedTask(reconcileTask, leaseUntil),
                    booking.getStatus()
            );
        }

        if (booking.getStatus() == BookingStatus.CONFIRMING_PAYMENT) {
            Optional<BookingRecoveryTask> existingOpt =
                    recoveryTaskRepository.findByBookingIdAndTaskType(booking.getId(), RecoveryTaskType.PAYMENT_CONFIRM);
            if (existingOpt.isPresent()) {
                BookingRecoveryTask existing = existingOpt.get();
                if (existing.getStatus() == RecoveryTaskStatus.PROCESSING
                        && existing.getLockedUntil() != null
                        && existing.getLockedUntil().isAfter(now)) {
                    return new PaymentConfirmBeginResult(
                            PaymentConfirmBeginAction.IN_FLIGHT,
                            null,
                            BookingStatus.CONFIRMING_PAYMENT
                    );
                }
            }
            BookingRecoveryTask claimed = upsertClaimedPaymentTask(
                    booking.getId(),
                    RecoveryTaskType.PAYMENT_CONFIRM,
                    "pay-confirm-" + booking.getId(),
                    "Confirm seat reservation for payment " + txRef,
                    eventId,
                    effectiveType,
                    txRef,
                    leaseUntil,
                    now
            );
            return new PaymentConfirmBeginResult(
                    PaymentConfirmBeginAction.CLAIMED,
                    toClaimedTask(claimed, leaseUntil),
                    BookingStatus.CONFIRMING_PAYMENT
            );
        }

        // PENDING_SEAT_LOCK or AWAITING_PAYMENT -> lock into CONFIRMING_PAYMENT before any HTTP call
        booking.setStatus(BookingStatus.CONFIRMING_PAYMENT);
        if (txRef != null) {
            booking.setTransactionReference(txRef);
        }
        bookingRepository.saveAndFlush(booking);

        BookingRecoveryTask claimed = upsertClaimedPaymentTask(
                booking.getId(),
                RecoveryTaskType.PAYMENT_CONFIRM,
                "pay-confirm-" + booking.getId(),
                "Confirm seat reservation for payment " + txRef,
                eventId,
                effectiveType,
                txRef,
                leaseUntil,
                now
        );
        return new PaymentConfirmBeginResult(
                PaymentConfirmBeginAction.CLAIMED,
                toClaimedTask(claimed, leaseUntil),
                BookingStatus.CONFIRMING_PAYMENT
        );
    }

    /**
     * TX2 (Success): verifies task lease ownership FIRST, records processed_events, transitions
     * CONFIRMING_PAYMENT -> CONFIRMED, and emits BookingConfirmedEvent atomically.
     */
    @Transactional
    public boolean completePaymentConfirmation(ClaimedRecoveryTask task, String correlationId) {
        Instant now = currentMillis();
        int updated = recoveryTaskRepository.markSucceededIfProcessingOwned(task.id(), task.lockedUntil(), now);
        if (updated == 0) {
            throw new LeaseLostException("Lost lease ownership on PAYMENT_CONFIRM task " + task.id());
        }

        Booking booking = bookingRepository.findForUpdateById(task.bookingId()).orElse(null);
        if (booking == null) {
            return false;
        }
        if (task.sourceEventId() != null) {
            String effectiveType = (task.sourceEventType() != null && !task.sourceEventType().isBlank())
                    ? task.sourceEventType()
                    : "PaymentSuccessEvent";
            processedEventRepository.insertIfAbsent(task.sourceEventId(), effectiveType, booking.getId(), now);
        }
        if (booking.getStatus() == BookingStatus.CONFIRMED) {
            return false;
        }
        if (booking.getStatus() != BookingStatus.CONFIRMING_PAYMENT
                && booking.getStatus() != BookingStatus.AWAITING_PAYMENT
                && booking.getStatus() != BookingStatus.PENDING_SEAT_LOCK) {
            log.error("Booking {} unexpectedly in terminal state {} after Inventory confirmed payment {}",
                    task.bookingId(), booking.getStatus(), task.transactionReference());
            throw new IllegalStateException("Cannot finalize payment confirmation in terminal booking state " + booking.getStatus());
        }

        String txRef = normalizeTxRef(task.transactionReference());
        if (txRef != null) {
            booking.setTransactionReference(txRef);
        }
        booking.setStatus(BookingStatus.CONFIRMED);
        booking.setConfirmedAt(now);
        Booking saved = bookingRepository.saveAndFlush(booking);

        List<String> seatNumbers = saved.getSeats().stream().map(BookingSeat::getSeatNumber).toList();
        BookingConfirmedEvent confirmedEvent = new BookingConfirmedEvent(
                saved.getId(),
                saved.getBookingReference(),
                saved.getUserId(),
                saved.getUserEmail(),
                saved.getShowId(),
                seatNumbers,
                saved.getTotalAmount(),
                saved.getCurrency(),
                saved.getTransactionReference(),
                now
        );
        outboxWriter.enqueue(
                "Booking",
                saved.getId().toString(),
                "BookingConfirmedEvent",
                KafkaTopics.BOOKING_CONFIRMED,
                correlationId,
                confirmedEvent
        );
        return true;
    }

    /**
     * TX2 (Inventory Rejected Confirm): transitions CONFIRMING_PAYMENT -> EXPIRED (on RESERVATION_EXPIRED)
     * or FAILED (on RESERVATION_RELEASED / conflict / 404 / 400) while recording a durable refund-reconciliation audit task.
     */
    @Transactional
    public void failPaymentConfirmationAfterRejection(
            ClaimedRecoveryTask task,
            String errorCode,
            String reason,
            String correlationId
    ) {
        Instant now = currentMillis();
        int updated = recoveryTaskRepository.markSucceededIfProcessingOwned(task.id(), task.lockedUntil(), now);
        if (updated == 0) {
            throw new LeaseLostException("Lost lease ownership on PAYMENT_CONFIRM task " + task.id());
        }

        Booking booking = bookingRepository.findForUpdateById(task.bookingId()).orElse(null);
        if (booking == null) {
            return;
        }
        if (task.sourceEventId() != null) {
            String effectiveType = (task.sourceEventType() != null && !task.sourceEventType().isBlank())
                    ? task.sourceEventType()
                    : "PaymentSuccessEvent";
            processedEventRepository.insertIfAbsent(task.sourceEventId(), effectiveType, booking.getId(), now);
        }
        if (booking.getStatus() == BookingStatus.CONFIRMED) {
            log.warn("Booking {} already CONFIRMED; ignoring post-payment confirm rejection", booking.getId());
            return;
        }
        if (booking.getStatus() != BookingStatus.CONFIRMING_PAYMENT
                && booking.getStatus() != BookingStatus.AWAITING_PAYMENT
                && booking.getStatus() != BookingStatus.PENDING_SEAT_LOCK) {
            return;
        }

        boolean expiredInInventory = "RESERVATION_EXPIRED".equals(errorCode);
        if (expiredInInventory) {
            booking.setStatus(BookingStatus.EXPIRED);
            booking.setExpiredAt(now);
            booking.setFailureReason(truncateReason(reason));
            Booking saved = bookingRepository.saveAndFlush(booking);
            BookingExpiredEvent expiredEvent = new BookingExpiredEvent(
                    saved.getId(),
                    saved.getBookingReference(),
                    saved.getUserId(),
                    saved.getUserEmail(),
                    saved.getShowId(),
                    now
            );
            outboxWriter.enqueue(
                    "Booking",
                    saved.getId().toString(),
                    "BookingExpiredEvent",
                    KafkaTopics.BOOKING_EXPIRED,
                    correlationId,
                    expiredEvent
            );
        } else {
            booking.setStatus(BookingStatus.FAILED);
            booking.setFailureReason(truncateReason(reason));
            Booking saved = bookingRepository.saveAndFlush(booking);
            enqueueCancellationEvent(saved, reason, correlationId);
        }

        // Track durable refund-reconciliation evidence AND enqueue a durable PAYMENT_REFUND recovery task
        // so paid transactions rejected by Inventory converge automatically even if Kafka is delayed.
        String txRef = task.transactionReference() != null ? task.transactionReference() : booking.getTransactionReference();
        String refundReason = "Refund required: payment " + txRef + " failed Inventory confirm (" + errorCode + ")";
        recordTerminalPaymentRefundAudit(
                booking.getId(),
                task.sourceEventId(),
                task.sourceEventType(),
                txRef,
                refundReason,
                RecoveryTaskStatus.SUCCEEDED,
                now
        );
        enqueueOrReopenPaymentRefund(
                booking.getId(),
                refundReason,
                task.sourceEventId(),
                task.sourceEventType(),
                txRef,
                now
        );
    }

    @Transactional
    public void schedulePaymentReconcileAfterConfirmExhausted(ClaimedRecoveryTask confirmTask, String reason) {
        if (confirmTask == null || confirmTask.bookingId() == null) {
            return;
        }
        Booking booking = bookingRepository.findForUpdateById(confirmTask.bookingId()).orElse(null);
        if (booking == null || booking.getStatus() != BookingStatus.CONFIRMING_PAYMENT) {
            return;
        }
        Instant now = currentMillis();
        String effectiveReason = truncateReason(
                "PAYMENT_CONFIRM exhausted retries; reconciling Inventory: "
                        + (reason != null && !reason.isBlank() ? reason : "downstream unavailable")
        );
        BookingRecoveryTask reconcileTask = recoveryTaskRepository
                .findByBookingIdAndTaskType(booking.getId(), RecoveryTaskType.PAYMENT_RECONCILE)
                .orElseGet(() -> BookingRecoveryTask.builder()
                        .bookingId(booking.getId())
                        .taskType(RecoveryTaskType.PAYMENT_RECONCILE)
                        .idempotencyKey("pay-reconcile-" + booking.getId())
                        .maxRetries(Math.max(defaultRecoveryMaxRetries, 6))
                        .build());
        if (reconcileTask.getStatus() == RecoveryTaskStatus.PENDING
                || reconcileTask.getStatus() == RecoveryTaskStatus.PROCESSING) {
            return;
        }
        reconcileTask.setReason(effectiveReason);
        reconcileTask.setStatus(RecoveryTaskStatus.PENDING);
        reconcileTask.setRetryCount(0);
        reconcileTask.setNextAttemptAt(now);
        reconcileTask.setLockedUntil(null);
        reconcileTask.setLastError(truncateError(effectiveReason));
        if (confirmTask.sourceEventId() != null) {
            reconcileTask.setSourceEventId(confirmTask.sourceEventId());
        }
        if (confirmTask.sourceEventType() != null) {
            reconcileTask.setSourceEventType(confirmTask.sourceEventType());
        }
        if (confirmTask.transactionReference() != null) {
            reconcileTask.setTransactionReference(confirmTask.transactionReference());
        }
        recoveryTaskRepository.saveAndFlush(reconcileTask);
    }

    /**
     * TX2 for durable PAYMENT_RECONCILE tasks handling both terminal-booking mismatches and
     * CONFIRMING_PAYMENT bookings whose PAYMENT_CONFIRM task exhausted retries.
     */
    @Transactional
    public PaymentReconcileOutcome applyPaymentReconcileOutcome(
            ClaimedRecoveryTask task,
            SeatReservationLookupResult lookup,
            String correlationId
    ) {
        Instant now = currentMillis();
        InventoryReservationStatus remoteStatus = lookup.status();
        Booking booking = bookingRepository.findForUpdateById(task.bookingId()).orElse(null);

        // Self-healing path for bookings stuck in CONFIRMING_PAYMENT after PAYMENT_CONFIRM exhaustion.
        if (booking != null && booking.getStatus() == BookingStatus.CONFIRMING_PAYMENT) {
            return reconcileConfirmingPaymentBooking(task, booking, remoteStatus, correlationId, now);
        }

        if (remoteStatus == InventoryReservationStatus.CONFIRMED) {
            String msg = "SPLIT_BRAIN: Inventory is CONFIRMED while booking " + task.bookingId()
                    + " is " + (booking != null ? booking.getStatus() : "MISSING")
                    + " for payment " + task.transactionReference();
            int updated = recoveryTaskRepository.markAttemptFailedIfProcessingOwned(
                    task.id(),
                    task.lockedUntil(),
                    RecoveryTaskStatus.FAILED,
                    task.retryCount() + 1,
                    now,
                    now,
                    truncateError(msg)
            );
            if (updated == 0) {
                throw new LeaseLostException("Lost lease ownership on PAYMENT_RECONCILE task " + task.id());
            }
            return new PaymentReconcileOutcome(true, false, RecoveryTaskStatus.FAILED, false, false);
        }

        String refundReason = "Refund required after payment mismatch reconciliation (booking="
                + (booking != null ? booking.getStatus() : "MISSING")
                + ", inventory=" + remoteStatus + ")";

        if (remoteStatus == InventoryReservationStatus.RESERVED) {
            if (booking != null && booking.getStatus() != BookingStatus.CONFIRMED) {
                enqueueOrReopenSeatRelease(
                        booking.getId(),
                        "Releasing active Inventory hold found during payment mismatch reconciliation",
                        now
                );
                enqueueOrReopenPaymentRefund(
                        booking.getId(),
                        refundReason,
                        task.sourceEventId(),
                        task.sourceEventType(),
                        task.transactionReference(),
                        now
                );
            }
            String msg = "Inventory was still RESERVED; SEAT_RELEASE and PAYMENT_REFUND queued for payment "
                    + task.transactionReference();
            int updated = recoveryTaskRepository.markReconcileCompletedIfProcessingOwned(
                    task.id(),
                    task.lockedUntil(),
                    now,
                    truncateError(msg)
            );
            if (updated == 0) {
                throw new LeaseLostException("Lost lease ownership on PAYMENT_RECONCILE task " + task.id());
            }
            return new PaymentReconcileOutcome(false, true, RecoveryTaskStatus.SUCCEEDED, booking != null && booking.getStatus() != BookingStatus.CONFIRMED, false);
        }

        boolean queuedRefund = false;
        if (booking != null && booking.getStatus() != BookingStatus.CONFIRMED) {
            enqueueOrReopenPaymentRefund(
                    booking.getId(),
                    refundReason,
                    task.sourceEventId(),
                    task.sourceEventType(),
                    task.transactionReference(),
                    now
            );
            queuedRefund = true;
        }
        String msg = "Verified Inventory status " + remoteStatus + "; durable PAYMENT_REFUND queued for payment "
                + task.transactionReference();
        int updated = recoveryTaskRepository.markReconcileCompletedIfProcessingOwned(
                task.id(),
                task.lockedUntil(),
                now,
                truncateError(msg)
        );
        if (updated == 0) {
            throw new LeaseLostException("Lost lease ownership on PAYMENT_RECONCILE task " + task.id());
        }
        return new PaymentReconcileOutcome(false, false, RecoveryTaskStatus.SUCCEEDED, queuedRefund, false);
    }

    private PaymentReconcileOutcome reconcileConfirmingPaymentBooking(
            ClaimedRecoveryTask task,
            Booking booking,
            InventoryReservationStatus remoteStatus,
            String correlationId,
            Instant now
    ) {
        if (remoteStatus == InventoryReservationStatus.CONFIRMED) {
            int updated = recoveryTaskRepository.markReconcileCompletedIfProcessingOwned(
                    task.id(),
                    task.lockedUntil(),
                    now,
                    "Self-healed CONFIRMING_PAYMENT -> CONFIRMED after verifying Inventory is CONFIRMED"
            );
            if (updated == 0) {
                throw new LeaseLostException("Lost lease ownership on PAYMENT_RECONCILE task " + task.id());
            }
            if (task.sourceEventId() != null) {
                processedEventRepository.insertIfAbsent(
                        task.sourceEventId(),
                        task.sourceEventType() != null ? task.sourceEventType() : "PaymentSuccessEvent",
                        booking.getId(),
                        now
                );
            }
            String txRef = normalizeTxRef(task.transactionReference());
            if (txRef != null) {
                booking.setTransactionReference(txRef);
            }
            booking.setStatus(BookingStatus.CONFIRMED);
            booking.setConfirmedAt(now);
            Booking saved = bookingRepository.saveAndFlush(booking);
            List<String> seatNumbers = saved.getSeats().stream().map(BookingSeat::getSeatNumber).toList();
            outboxWriter.enqueue(
                    "Booking",
                    saved.getId().toString(),
                    "BookingConfirmedEvent",
                    KafkaTopics.BOOKING_CONFIRMED,
                    correlationId,
                    new BookingConfirmedEvent(
                            saved.getId(),
                            saved.getBookingReference(),
                            saved.getUserId(),
                            saved.getUserEmail(),
                            saved.getShowId(),
                            seatNumbers,
                            saved.getTotalAmount(),
                            saved.getCurrency(),
                            saved.getTransactionReference(),
                            now
                    )
            );
            return new PaymentReconcileOutcome(false, false, RecoveryTaskStatus.SUCCEEDED, false, true);
        }

        if (remoteStatus == InventoryReservationStatus.RESERVED) {
            // Re-open PAYMENT_CONFIRM so BookingRecoveryScheduler retries Inventory confirm safely.
            int updated = recoveryTaskRepository.markReconcileCompletedIfProcessingOwned(
                    task.id(),
                    task.lockedUntil(),
                    now,
                    "Inventory is still RESERVED; reopened PAYMENT_CONFIRM retry"
            );
            if (updated == 0) {
                throw new LeaseLostException("Lost lease ownership on PAYMENT_RECONCILE task " + task.id());
            }
            reopenPaymentConfirmTask(booking.getId(), task, now);
            return new PaymentReconcileOutcome(false, false, RecoveryTaskStatus.SUCCEEDED, false, false);
        }

        // RELEASED / EXPIRED / NOT_FOUND -> finalize booking failure/expiry and durably queue refund.
        int updated = recoveryTaskRepository.markReconcileCompletedIfProcessingOwned(
                task.id(),
                task.lockedUntil(),
                now,
                "Resolved CONFIRMING_PAYMENT against Inventory status " + remoteStatus + "; durable PAYMENT_REFUND queued"
        );
        if (updated == 0) {
            throw new LeaseLostException("Lost lease ownership on PAYMENT_RECONCILE task " + task.id());
        }
        String reason = "Seat reservation unavailable during payment confirmation reconciliation (" + remoteStatus + ")";
        if (remoteStatus == InventoryReservationStatus.EXPIRED) {
            booking.setStatus(BookingStatus.EXPIRED);
            booking.setExpiredAt(now);
            booking.setFailureReason(truncateReason(reason));
            Booking saved = bookingRepository.saveAndFlush(booking);
            outboxWriter.enqueue(
                    "Booking",
                    saved.getId().toString(),
                    "BookingExpiredEvent",
                    KafkaTopics.BOOKING_EXPIRED,
                    correlationId,
                    new BookingExpiredEvent(
                            saved.getId(),
                            saved.getBookingReference(),
                            saved.getUserId(),
                            saved.getUserEmail(),
                            saved.getShowId(),
                            now
                    )
            );
        } else {
            booking.setStatus(BookingStatus.FAILED);
            booking.setFailureReason(truncateReason(reason));
            Booking saved = bookingRepository.saveAndFlush(booking);
            enqueueCancellationEvent(saved, reason, correlationId);
        }
        String txRef = task.transactionReference() != null ? task.transactionReference() : booking.getTransactionReference();
        enqueueOrReopenPaymentRefund(
                booking.getId(),
                "Refund required: booking failed confirmation reconciliation (" + remoteStatus + ")",
                task.sourceEventId(),
                task.sourceEventType(),
                txRef,
                now
        );
        return new PaymentReconcileOutcome(false, false, RecoveryTaskStatus.SUCCEEDED, true, false);
    }

    private void enqueueReconcileForExhaustedConfirmTasks(Instant now) {
        List<BookingRecoveryTask> failedConfirms = recoveryTaskRepository.findByTaskTypeAndStatusOrderByNextAttemptAtAsc(
                RecoveryTaskType.PAYMENT_CONFIRM,
                RecoveryTaskStatus.FAILED,
                org.springframework.data.domain.PageRequest.of(0, 50)
        );
        for (BookingRecoveryTask failed : failedConfirms) {
            Booking booking = bookingRepository.findById(failed.getBookingId()).orElse(null);
            if (booking == null || booking.getStatus() != BookingStatus.CONFIRMING_PAYMENT) {
                continue;
            }
            if (recoveryTaskRepository.findByBookingIdAndTaskType(booking.getId(), RecoveryTaskType.PAYMENT_RECONCILE).isPresent()) {
                continue;
            }
            recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                    .bookingId(booking.getId())
                    .taskType(RecoveryTaskType.PAYMENT_RECONCILE)
                    .idempotencyKey("pay-reconcile-" + booking.getId())
                    .reason("PAYMENT_CONFIRM lease expired at max retries; reconciling Inventory")
                    .status(RecoveryTaskStatus.PENDING)
                    .retryCount(0)
                    .maxRetries(Math.max(defaultRecoveryMaxRetries, 6))
                    .nextAttemptAt(now)
                    .sourceEventId(failed.getSourceEventId())
                    .sourceEventType(failed.getSourceEventType())
                    .transactionReference(failed.getTransactionReference())
                    .build());
        }
    }

    private void reopenPaymentConfirmTask(UUID bookingId, ClaimedRecoveryTask reconcileTask, Instant now) {
        BookingRecoveryTask confirmTask = recoveryTaskRepository
                .findByBookingIdAndTaskType(bookingId, RecoveryTaskType.PAYMENT_CONFIRM)
                .orElseGet(() -> BookingRecoveryTask.builder()
                        .bookingId(bookingId)
                        .taskType(RecoveryTaskType.PAYMENT_CONFIRM)
                        .idempotencyKey("pay-confirm-" + bookingId)
                        .maxRetries(Math.max(defaultRecoveryMaxRetries, 6))
                        .build());
        confirmTask.setStatus(RecoveryTaskStatus.PENDING);
        confirmTask.setRetryCount(0);
        confirmTask.setNextAttemptAt(now);
        confirmTask.setLockedUntil(null);
        confirmTask.setReason("Reopened after verifying Inventory is still RESERVED");
        confirmTask.setLastError(null);
        if (reconcileTask.sourceEventId() != null) {
            confirmTask.setSourceEventId(reconcileTask.sourceEventId());
        }
        if (reconcileTask.sourceEventType() != null) {
            confirmTask.setSourceEventType(reconcileTask.sourceEventType());
        }
        if (reconcileTask.transactionReference() != null) {
            confirmTask.setTransactionReference(reconcileTask.transactionReference());
        }
        recoveryTaskRepository.saveAndFlush(confirmTask);
    }

    private void enqueueOrReopenPaymentRefund(
            UUID bookingId,
            String reason,
            UUID sourceEventId,
            String sourceEventType,
            String txRef,
            Instant now
    ) {
        String normalizedReason = truncateReason(reason != null && !reason.isBlank() ? reason : "Payment refund required");
        Optional<BookingRecoveryTask> existingOpt =
                recoveryTaskRepository.findByBookingIdAndTaskType(bookingId, RecoveryTaskType.PAYMENT_REFUND);
        if (existingOpt.isEmpty()) {
            recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                    .bookingId(bookingId)
                    .taskType(RecoveryTaskType.PAYMENT_REFUND)
                    .idempotencyKey("pay-refund-" + bookingId)
                    .reason(normalizedReason)
                    .status(RecoveryTaskStatus.PENDING)
                    .retryCount(0)
                    .maxRetries(Math.max(defaultRecoveryMaxRetries, 6))
                    .nextAttemptAt(now)
                    .sourceEventId(sourceEventId)
                    .sourceEventType(sourceEventType)
                    .transactionReference(txRef)
                    .build());
            return;
        }
        BookingRecoveryTask existing = existingOpt.get();
        if (existing.getStatus() == RecoveryTaskStatus.SUCCEEDED
                || existing.getStatus() == RecoveryTaskStatus.PROCESSING
                || existing.getStatus() == RecoveryTaskStatus.PENDING) {
            return;
        }
        existing.setStatus(RecoveryTaskStatus.PENDING);
        existing.setReason(normalizedReason);
        existing.setRetryCount(0);
        existing.setNextAttemptAt(now);
        existing.setLockedUntil(null);
        existing.setLastError(null);
        recoveryTaskRepository.saveAndFlush(existing);
    }

    @Transactional
    public boolean cancelBookingFromPaymentFailure(
            UUID eventId,
            String eventType,
            PaymentFailedEvent payload,
            String correlationId
    ) {
        Instant now = currentMillis();
        Booking booking = bookingRepository.findForUpdateById(payload.bookingId()).orElse(null);
        int inserted = processedEventRepository.insertIfAbsent(eventId, eventType, payload.bookingId(), now);
        if (inserted == 0) {
            return false;
        }
        if (booking == null) {
            return false;
        }
        if (booking.getStatus() == BookingStatus.CONFIRMED || booking.getStatus() == BookingStatus.CONFIRMING_PAYMENT) {
            log.warn("Refusing payment-failure cancellation for booking {} in status {}",
                    payload.bookingId(), booking.getStatus());
            return false;
        }
        if (booking.getStatus() != BookingStatus.AWAITING_PAYMENT
                && booking.getStatus() != BookingStatus.PENDING_SEAT_LOCK) {
            return false;
        }

        String reason = (payload.failureReason() != null && !payload.failureReason().isBlank())
                ? payload.failureReason().trim()
                : "Payment failed";
        booking.setStatus(BookingStatus.CANCELLED);
        booking.setCancelledAt(now);
        booking.setFailureReason(truncateReason(reason));
        Booking saved = bookingRepository.saveAndFlush(booking);
        enqueueCancellationEvent(saved, reason, correlationId);
        enqueueOrReopenSeatRelease(saved.getId(), reason, now);
        return true;
    }

    private BookingRecoveryTask upsertClaimedPaymentTask(
            UUID bookingId,
            RecoveryTaskType taskType,
            String idempotencyKey,
            String reason,
            UUID sourceEventId,
            String sourceEventType,
            String txRef,
            Instant leaseUntil,
            Instant now
    ) {
        BookingRecoveryTask task = recoveryTaskRepository.findByBookingIdAndTaskType(bookingId, taskType)
                .orElseGet(() -> BookingRecoveryTask.builder()
                        .bookingId(bookingId)
                        .taskType(taskType)
                        .idempotencyKey(idempotencyKey)
                        .maxRetries(Math.max(defaultRecoveryMaxRetries, 6))
                        .build());
        task.setReason(truncateReason(reason));
        task.setStatus(RecoveryTaskStatus.PROCESSING);
        task.setNextAttemptAt(now);
        task.setLockedUntil(leaseUntil);
        task.setLastError(null);
        if (sourceEventId != null) {
            task.setSourceEventId(sourceEventId);
        }
        if (sourceEventType != null) {
            task.setSourceEventType(sourceEventType);
        }
        if (txRef != null) {
            task.setTransactionReference(txRef);
        }
        return recoveryTaskRepository.saveAndFlush(task);
    }

    private void recordTerminalPaymentRefundAudit(
            UUID bookingId,
            UUID sourceEventId,
            String sourceEventType,
            String txRef,
            String auditMessage,
            RecoveryTaskStatus status,
            Instant now
    ) {
        BookingRecoveryTask task = recoveryTaskRepository
                .findByBookingIdAndTaskType(bookingId, RecoveryTaskType.PAYMENT_RECONCILE)
                .orElseGet(() -> BookingRecoveryTask.builder()
                        .bookingId(bookingId)
                        .taskType(RecoveryTaskType.PAYMENT_RECONCILE)
                        .idempotencyKey("pay-reconcile-" + bookingId)
                        .maxRetries(Math.max(defaultRecoveryMaxRetries, 6))
                        .build());
        task.setReason(truncateReason(auditMessage));
        task.setStatus(status);
        task.setLockedUntil(null);
        task.setNextAttemptAt(now);
        task.setLastAttemptAt(now);
        task.setLastError(truncateError(auditMessage));
        if (sourceEventId != null) {
            task.setSourceEventId(sourceEventId);
        }
        if (sourceEventType != null) {
            task.setSourceEventType(sourceEventType);
        }
        if (txRef != null) {
            task.setTransactionReference(txRef);
        }
        recoveryTaskRepository.saveAndFlush(task);
    }

    private String normalizeTxRef(String rawTxRef) {
        if (rawTxRef == null || rawTxRef.isBlank()) {
            return null;
        }
        String trimmed = rawTxRef.trim();
        return trimmed.length() > 64 ? trimmed.substring(0, 64) : trimmed;
    }

    private long computeExponentialBackoffMs(int exponent, long initialMs, long maxMs) {
        int clampedExponent = Math.max(0, Math.min(exponent, 20));
        long multiplier = 1L << clampedExponent;
        if (initialMs > Long.MAX_VALUE / multiplier) {
            return maxMs;
        }
        return Math.min(maxMs, initialMs * multiplier);
    }

    private Instant currentMillis() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    private String truncateReason(String reason) {
        if (reason == null) {
            return null;
        }
        String trimmed = reason.trim();
        return trimmed.length() > 255 ? trimmed.substring(0, 255) : trimmed;
    }

    private String truncateError(String error) {
        if (error == null || error.isBlank()) {
            return "Unknown recovery error";
        }
        String trimmed = error.trim();
        return trimmed.length() > MAX_ERROR_LENGTH ? trimmed.substring(0, MAX_ERROR_LENGTH) : trimmed;
    }
}
