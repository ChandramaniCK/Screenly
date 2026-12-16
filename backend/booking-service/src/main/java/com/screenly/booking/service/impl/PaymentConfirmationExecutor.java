package com.screenly.booking.service.impl;

import com.screenly.booking.client.SeatInventoryClient;
import com.screenly.booking.client.SeatReservationLookupResult;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ResourceNotFoundException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Executes leased Inventory payment-confirmation and payment-mismatch reconciliation calls outside database
 * transactions, preserving atomic lease-fenced state transitions in PostgreSQL.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentConfirmationExecutor {

    private final BookingTransactionService transactionService;
    private final SeatInventoryClient seatInventoryClient;
    private final SeatReleaseExecutor seatReleaseExecutor;
    private final ObjectProvider<MeterRegistry> meterRegistryProvider;

    @Value("${screenly.booking.recovery.lease-duration-ms:120000}")
    private long leaseDurationMs = 120000L;

    @Value("${screenly.booking.recovery.initial-backoff-ms:5000}")
    private long initialBackoffMs = 5000L;

    @Value("${screenly.booking.recovery.max-backoff-ms:120000}")
    private long maxBackoffMs = 120000L;

    public long getLeaseDurationMs() {
        return leaseDurationMs;
    }

    public void executeClaimedConfirmation(
            BookingTransactionService.ClaimedRecoveryTask task,
            String correlationId,
            boolean rethrowTransient
    ) {
        try {
            seatInventoryClient.confirmSeats(
                    task.bookingId(),
                    task.transactionReference(),
                    "confirm-" + task.bookingId(),
                    correlationId
            );
        } catch (ConflictException | ResourceNotFoundException | BadRequestException ex) {
            log.warn("Inventory rejected confirmation for booking {} ({}): {}",
                    task.bookingId(), ex.getErrorCode(), ex.getMessage());
            transactionService.failPaymentConfirmationAfterRejection(
                    task,
                    ex.getErrorCode(),
                    ex.getMessage(),
                    correlationId
            );
            incrementCounter("screenly.booking.payment.refund_required", "reason", ex.getErrorCode());
            return;
        } catch (DownstreamServiceException ex) {
            handleRetryableConfirmationError(task, ex.getMessage());
            if (rethrowTransient) {
                throw ex;
            }
            return;
        } catch (RuntimeException ex) {
            handleRetryableConfirmationError(task, ex.getMessage());
            if (rethrowTransient) {
                throw ex;
            }
            return;
        }

        // Inventory is now CONFIRMED; complete Booking confirmation in TX2.
        try {
            transactionService.completePaymentConfirmation(task, correlationId);
        } catch (BookingTransactionService.LeaseLostException ex) {
            log.warn("Lost lease ownership on PAYMENT_CONFIRM task {} for booking {}: {}",
                    task.id(), task.bookingId(), ex.getMessage());
        } catch (RuntimeException ex) {
            // Requeue/backoff best-effort so BookingRecoveryScheduler still heals if DB recovers later.
            tryMarkRetryBestEffort(task, ex.getMessage());
            incrementCounter("screenly.booking.payment.confirm_retry", "stage", "tx2_persistence");
            if (rethrowTransient) {
                throw ex;
            }
        }
    }

    public void executeClaimedReconciliation(
            BookingTransactionService.ClaimedRecoveryTask task,
            String correlationId
    ) {
        SeatReservationLookupResult lookup;
        try {
            lookup = seatInventoryClient.getReservationStatus(task.bookingId(), correlationId);
        } catch (RuntimeException ex) {
            tryMarkRetryBestEffort(task, ex.getMessage());
            incrementCounter("screenly.booking.payment.reconcile_retry", "stage", "inventory_lookup");
            return;
        }

        BookingTransactionService.PaymentReconcileOutcome outcome =
                transactionService.applyPaymentReconcileOutcome(task, lookup, correlationId);
        if (outcome.splitBrainAnomaly()) {
            log.error("SPLIT_BRAIN detected on PAYMENT_RECONCILE for booking {} (task {}): Inventory is CONFIRMED while booking is terminal",
                    task.bookingId(), task.id());
            incrementCounter("screenly.booking.payment.split_brain", "reason", "inventory_confirmed_terminal_booking");
            return;
        }

        incrementCounter("screenly.booking.payment.refund_required", "reason", "terminal_booking_payment");
        if (outcome.releaseTriggered()) {
            seatReleaseExecutor.executeImmediateRelease(task.bookingId(), correlationId);
        }
    }

    public void recordTerminalMismatchMetric(String bookingStatus) {
        incrementCounter("screenly.booking.payment.mismatch", "booking_status", bookingStatus != null ? bookingStatus : "UNKNOWN");
    }

    private void handleRetryableConfirmationError(
            BookingTransactionService.ClaimedRecoveryTask task,
            String errorMessage
    ) {
        BookingTransactionService.RecoveryAttemptOutcome outcome = transactionService.markRecoveryRetryOrExhausted(
                task,
                initialBackoffMs,
                maxBackoffMs,
                errorMessage
        );
        if (!outcome.updated()) {
            return;
        }
        if (outcome.nextStatus() == RecoveryTaskStatus.FAILED) {
            log.error("PAYMENT_CONFIRM task {} for booking {} exhausted retries ({}) and is marked FAILED: {}",
                    task.id(), task.bookingId(), outcome.retryCount(), errorMessage);
            incrementCounter("screenly.booking.payment.confirm_failed", "reason", "retries_exhausted");
        } else {
            incrementCounter("screenly.booking.payment.confirm_retry", "stage", "inventory_http");
        }
    }

    private void tryMarkRetryBestEffort(BookingTransactionService.ClaimedRecoveryTask task, String errorMessage) {
        try {
            transactionService.markRecoveryRetryOrExhausted(task, initialBackoffMs, maxBackoffMs, errorMessage);
        } catch (RuntimeException suppressed) {
            log.warn("Could not immediately update retry state on recovery task {} for booking {}; lease expiry will recover: {}",
                    task.id(), task.bookingId(), suppressed.getMessage());
        }
    }

    private void incrementCounter(String name, String tagKey, String tagValue) {
        MeterRegistry registry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        if (registry != null) {
            Counter.builder(name)
                    .tag(tagKey, tagValue != null ? tagValue : "unknown")
                    .register(registry)
                    .increment();
        }
    }
}
