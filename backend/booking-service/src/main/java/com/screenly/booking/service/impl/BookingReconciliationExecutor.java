package com.screenly.booking.service.impl;

import com.screenly.booking.client.InventoryReservationStatus;
import com.screenly.booking.client.SeatInventoryClient;
import com.screenly.booking.client.SeatReservationLookupResult;
import com.screenly.booking.entity.OutboxStatus;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.entity.ReservationMode;
import com.screenly.booking.exception.DownstreamServiceException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Executes leased STALE_LOCK_RECONCILE work in three strict phases:
 * TX1 claim/evidence snapshot -> non-transactional Inventory HTTP lookup -> TX2 lease-gated outcome.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BookingReconciliationExecutor {

    private final BookingTransactionService transactionService;
    private final SeatInventoryClient seatInventoryClient;
    private final SeatReleaseExecutor seatReleaseExecutor;
    private final ObjectProvider<MeterRegistry> meterRegistryProvider;

    @Value("${screenly.booking.reconciliation.sync-abandon-grace-ms:15000}")
    private long syncAbandonGraceMs = 15000L;

    @Value("${screenly.booking.reconciliation.initial-backoff-ms:5000}")
    private long initialBackoffMs = 5000L;

    @Value("${screenly.booking.reconciliation.max-backoff-ms:60000}")
    private long maxBackoffMs = 60000L;

    public void processDueReconciliationBatch(int batchSize, long leaseDurationMs) {
        BookingTransactionService.ReconciliationClaimBatch batch =
                transactionService.claimDueReconciliationTasks(batchSize, leaseDurationMs);

        if (batch.expiredLeaseFailures() > 0) {
            log.error("Marked {} STALE_LOCK_RECONCILE task(s) FAILED after lease expiry exhaustion",
                    batch.expiredLeaseFailures());
            incrementOutcomeMetric("UNKNOWN", "LEASE_EXPIRED_FAILED", batch.expiredLeaseFailures());
            incrementFailureMetric("LEASE_EXPIRED", batch.expiredLeaseFailures());
        }
        if (batch.expiredLeaseRequeued() > 0) {
            log.warn("Requeued {} STALE_LOCK_RECONCILE task(s) after PROCESSING lease expiry",
                    batch.expiredLeaseRequeued());
            incrementOutcomeMetric("UNKNOWN", "LEASE_REQUEUED", batch.expiredLeaseRequeued());
        }

        for (java.util.UUID releaseBookingId : batch.releaseTriggeredBookingIds()) {
            try {
                seatReleaseExecutor.executeImmediateRelease(releaseBookingId, releaseBookingId.toString());
            } catch (Exception ex) {
                log.warn("Immediate compensating release failed for terminal booking {}; durable SEAT_RELEASE remains scheduled: {}",
                        releaseBookingId, ex.getMessage());
            }
        }

        for (BookingTransactionService.ClaimedReconciliationTask task : batch.tasks()) {
            reconcileClaimedTask(task);
        }
    }

    public void reconcileClaimedTask(BookingTransactionService.ClaimedReconciliationTask task) {
        String modeTag = task.reservationMode() != null ? task.reservationMode().name() : "UNKNOWN";
        boolean hasAnyReply = task.hasSeatsReservedReply()
                || task.hasSeatsReservationFailedReply()
                || task.hasSeatsExpiredReply();

        // ASYNC_EVENT with un-published outbox command and no reply waits without exhausting retry budget
        if (task.reservationMode() == ReservationMode.ASYNC_EVENT
                && !hasAnyReply
                && task.outboxPresent()
                && (task.outboxStatus() == OutboxStatus.PENDING || task.outboxStatus() == OutboxStatus.PROCESSING)) {
            applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.WAIT_ASYNC,
                    null,
                    "Awaiting outbox publication (status=" + task.outboxStatus() + ")",
                    "ASYNC_OUTBOX_PENDING"
            );
            return;
        }

        SeatReservationLookupResult lookup;
        try {
            lookup = seatInventoryClient.getReservationStatus(task.bookingId(), task.bookingId().toString());
        } catch (DownstreamServiceException ex) {
            log.warn("Transient Inventory lookup failure reconciling booking {} (mode {}): {}",
                    task.bookingId(), modeTag, ex.getMessage());
            applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.RETRY_BACKOFF,
                    null,
                    ex.getMessage(),
                    "INFRA_ERROR"
            );
            return;
        } catch (RuntimeException ex) {
            log.warn("Unexpected Inventory lookup error reconciling booking {} (mode {}): {}",
                    task.bookingId(), modeTag, ex.getMessage());
            applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.RETRY_BACKOFF,
                    null,
                    ex.getMessage(),
                    "INFRA_ERROR"
            );
            return;
        }

        handleLookupResult(task, modeTag, lookup);
    }

    private void handleLookupResult(
            BookingTransactionService.ClaimedReconciliationTask task,
            String modeTag,
            SeatReservationLookupResult lookup
    ) {
        InventoryReservationStatus status = lookup.status();
        switch (status) {
            case RESERVED -> applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.PROMOTE_AWAITING_PAYMENT,
                    lookup.lockExpiresAt(),
                    "Recovered active Inventory reservation",
                    "PROMOTED_AWAITING_PAYMENT"
            );
            case RELEASED -> applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.MARK_FAILED,
                    null,
                    "Seats were already released in Inventory",
                    "RESOLVED_RELEASED"
            );
            case EXPIRED -> applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.MARK_EXPIRED,
                    null,
                    "Seat reservation expired in Inventory",
                    "RESOLVED_EXPIRED"
            );
            case CONFIRMED -> applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.PERMANENT_ANOMALY,
                    null,
                    "Operational anomaly: Inventory reports CONFIRMED while booking is PENDING_SEAT_LOCK",
                    "CONFIRMED_ANOMALY"
            );
            case NOT_FOUND -> handleNotFound(task, modeTag);
        }
    }

    private void handleNotFound(BookingTransactionService.ClaimedReconciliationTask task, String modeTag) {
        if (task.reservationMode() == ReservationMode.SYNC_HTTP) {
            Instant abandonEligibleAt = task.bookingCreatedAt().plusMillis(Math.max(syncAbandonGraceMs, 0L));
            if (Instant.now().isBefore(abandonEligibleAt)) {
                applyOutcomeSafely(
                        task,
                        modeTag,
                        BookingTransactionService.ReconciliationAction.WAIT_ASYNC,
                        null,
                        "Synchronous reservation request still within in-flight grace window",
                        "SYNC_IN_FLIGHT_GRACE"
                );
                return;
            }
            applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.MARK_FAILED,
                    null,
                    "Booking remained in PENDING_SEAT_LOCK without an Inventory reservation",
                    "RESOLVED_SYNC_ABANDONED"
            );
            return;
        }

        // Distinguish processed Kafka reply types before falling back to wait logic
        if (task.hasSeatsReservationFailedReply()
                && !task.hasSeatsReservedReply()
                && !task.hasSeatsExpiredReply()) {
            applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.MARK_FAILED,
                    null,
                    "SeatsReservationFailedEvent processed and Inventory reports NOT_FOUND",
                    "RESOLVED_ASYNC_FAILED_REPLY"
            );
            return;
        }
        if (task.hasSeatsExpiredReply() && !task.hasSeatsReservedReply()) {
            applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.MARK_EXPIRED,
                    null,
                    "SeatsExpiredEvent processed and Inventory reports NOT_FOUND",
                    "RESOLVED_EXPIRED_REPLY"
            );
            return;
        }
        if (task.hasSeatsReservedReply()) {
            log.warn("Booking {} has processed SeatsReservedEvent while Inventory now reports NOT_FOUND; awaiting expiry or late resolution",
                    task.bookingId());
            applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.WAIT_ASYNC,
                    null,
                    "SeatsReservedEvent was processed but Inventory returned NOT_FOUND; waiting until expiry",
                    "ASYNC_RESERVED_REPLY_NOT_FOUND"
            );
            return;
        }

        // ASYNC_EVENT without reply: NOT_FOUND must never automatically fail or exhaust retry budget
        if (!task.outboxPresent()) {
            log.error("Booking {} is ASYNC_EVENT but SeatReservationRequestedEvent outbox record is missing",
                    task.bookingId());
            applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.WAIT_ASYNC,
                    null,
                    "Missing SeatReservationRequestedEvent outbox record",
                    "ASYNC_MISSING_OUTBOX"
            );
            return;
        }

        if (task.outboxStatus() == OutboxStatus.FAILED) {
            log.warn("Booking {} has FAILED outbox command with Inventory NOT_FOUND; publication treated as ambiguous",
                    task.bookingId());
            applyOutcomeSafely(
                    task,
                    modeTag,
                    BookingTransactionService.ReconciliationAction.WAIT_ASYNC,
                    null,
                    "Outbox command FAILED with potentially ambiguous publication; Inventory returned NOT_FOUND",
                    "ASYNC_OUTBOX_FAILED_AMBIGUOUS"
            );
            return;
        }

        // outboxStatus == PUBLISHED (or non-terminal): published does not guarantee Inventory has consumed it yet
        applyOutcomeSafely(
                task,
                modeTag,
                BookingTransactionService.ReconciliationAction.WAIT_ASYNC,
                null,
                "Reservation command published (retries=" + task.outboxRetryCount()
                        + ", replies=" + task.processedReplyCount() + "); awaiting Inventory consumption",
                "ASYNC_AWAITING_CONSUME"
        );
    }

    private void applyOutcomeSafely(
            BookingTransactionService.ClaimedReconciliationTask task,
            String modeTag,
            BookingTransactionService.ReconciliationAction action,
            Instant lockExpiresAt,
            String message,
            String outcomeTag
    ) {
        BookingTransactionService.ReconciliationTxResult result;
        try {
            result = invokeTx2WithOptimisticRetry(task, action, lockExpiresAt, message, outcomeTag);
        } catch (BookingTransactionService.LeaseLostException ex) {
            log.warn("Lease lost during reconciliation TX2 for booking {} (task {}): {}",
                    task.bookingId(), task.taskId(), ex.getMessage());
            incrementOutcomeMetric(modeTag, "LEASE_LOST", 1);
            return;
        } catch (OptimisticLockingFailureException ex) {
            log.warn("Optimistic lock conflict applying reconciliation TX2 for booking {} (task {}); remaining tasks unaffected: {}",
                    task.bookingId(), task.taskId(), ex.getMessage());
            incrementOutcomeMetric(modeTag, "OPTIMISTIC_CONFLICT", 1);
            return;
        }

        incrementOutcomeMetric(modeTag, result.outcomeTag(), 1);
        if (result.taskStatus() == RecoveryTaskStatus.FAILED) {
            log.error("Reconciliation task {} for booking {} marked FAILED ({}): {}",
                    task.taskId(), task.bookingId(), result.outcomeTag(), message);
            incrementFailureMetric(result.outcomeTag(), 1);
        }

        if (result.triggerImmediateRelease()) {
            try {
                seatReleaseExecutor.executeImmediateRelease(task.bookingId(), task.bookingId().toString());
            } catch (Exception ex) {
                log.warn("Immediate compensating release failed for booking {} after reconciliation; durable SEAT_RELEASE remains scheduled: {}",
                        task.bookingId(), ex.getMessage());
            }
        }
    }

    private BookingTransactionService.ReconciliationTxResult invokeTx2WithOptimisticRetry(
            BookingTransactionService.ClaimedReconciliationTask task,
            BookingTransactionService.ReconciliationAction action,
            Instant lockExpiresAt,
            String message,
            String outcomeTag
    ) {
        try {
            return transactionService.applyReconciliationOutcome(
                    task,
                    action,
                    lockExpiresAt,
                    message,
                    outcomeTag,
                    initialBackoffMs,
                    maxBackoffMs
            );
        } catch (OptimisticLockingFailureException ex) {
            return transactionService.applyReconciliationOutcome(
                    task,
                    action,
                    lockExpiresAt,
                    message,
                    outcomeTag,
                    initialBackoffMs,
                    maxBackoffMs
            );
        }
    }

    private void incrementOutcomeMetric(String mode, String result, double amount) {
        MeterRegistry registry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        if (registry != null) {
            Counter.builder("screenly.booking.reconciliation.outcome")
                    .description("Reconciliation task outcomes by reservation mode and decision")
                    .tag("mode", mode)
                    .tag("result", result)
                    .register(registry)
                    .increment(amount);
        }
    }

    private void incrementFailureMetric(String reason, double amount) {
        MeterRegistry registry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        if (registry != null) {
            Counter.builder("screenly.booking.reconciliation.failed")
                    .description("Total STALE_LOCK_RECONCILE tasks marked permanently FAILED")
                    .tag("task_type", "STALE_LOCK_RECONCILE")
                    .tag("reason", reason)
                    .register(registry)
                    .increment(amount);
        }
    }
}
