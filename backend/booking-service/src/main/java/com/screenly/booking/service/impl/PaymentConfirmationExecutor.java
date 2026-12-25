package com.screenly.booking.service.impl;

import com.screenly.booking.client.PaymentClient;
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

import java.util.UUID;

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
    private final PaymentClient paymentClient;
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
            executeImmediatePaymentRefund(task.bookingId(), correlationId);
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
        if (outcome.confirmHealed()) {
            log.info("Self-healed CONFIRMING_PAYMENT booking {} to CONFIRMED via PAYMENT_RECONCILE", task.bookingId());
            incrementCounter("screenly.booking.payment.confirm_healed", "reason", "inventory_already_confirmed");
            return;
        }
        if (outcome.splitBrainAnomaly()) {
            log.error("SPLIT_BRAIN detected on PAYMENT_RECONCILE for booking {} (task {}): Inventory is CONFIRMED while booking is terminal",
                    task.bookingId(), task.id());
            incrementCounter("screenly.booking.payment.split_brain", "reason", "inventory_confirmed_terminal_booking");
            return;
        }

        if (outcome.refundQueued() || outcome.releaseTriggered()) {
            incrementCounter("screenly.booking.payment.refund_required", "reason", "terminal_booking_payment");
        }
        if (outcome.releaseTriggered()) {
            seatReleaseExecutor.executeImmediateRelease(task.bookingId(), correlationId);
        }
        if (outcome.refundQueued()) {
            executeImmediatePaymentRefund(task.bookingId(), correlationId);
        }
    }

    public void executeImmediatePaymentRefund(UUID bookingId, String correlationId) {
        if (bookingId == null) {
            return;
        }
        transactionService.claimSinglePaymentRefundTask(bookingId, leaseDurationMs)
                .ifPresent(task -> executeClaimedPaymentRefund(task, correlationId));
    }

    public void executeClaimedPaymentRefund(
            BookingTransactionService.ClaimedRecoveryTask task,
            String correlationId
    ) {
        PaymentClient.RefundTriggerResult result;
        try {
            result = paymentClient.triggerRefund(task.bookingId(), task.reason(), correlationId);
        } catch (BadRequestException ex) {
            transactionService.markRecoveryPermanentFailure(
                    task.id(),
                    task.lockedUntil(),
                    task.retryCount(),
                    ex.getMessage()
            );
            incrementCounter("screenly.booking.payment.refund_failed", "reason", "bad_request");
            return;
        } catch (RuntimeException ex) {
            BookingTransactionService.RecoveryAttemptOutcome outcome = transactionService.markRecoveryRetryOrExhausted(
                    task,
                    initialBackoffMs,
                    maxBackoffMs,
                    ex.getMessage()
            );
            if (outcome.updated() && outcome.nextStatus() == RecoveryTaskStatus.FAILED) {
                log.error("PAYMENT_REFUND task {} for booking {} exhausted retries: {}",
                        task.id(), task.bookingId(), ex.getMessage());
                incrementCounter("screenly.booking.payment.refund_failed", "reason", "retries_exhausted");
            }
            return;
        }

        switch (result.outcome()) {
            case SUCCEEDED, QUEUED_OR_IN_PROGRESS ->
                    transactionService.markRecoverySucceeded(task.id(), task.lockedUntil());
            case NO_PAYMENT, NOT_REFUNDABLE -> {
                log.info("PAYMENT_REFUND task {} for booking {} completed without refund ({}): {}",
                        task.id(), task.bookingId(), result.outcome(), result.detail());
                transactionService.markRecoverySucceeded(task.id(), task.lockedUntil());
            }
            case NOT_FOUND -> {
                // Payment projection/row may still be in flight; retry with backoff until exhausted.
                transactionService.markRecoveryRetryOrExhausted(
                        task,
                        initialBackoffMs,
                        maxBackoffMs,
                        result.detail() != null ? result.detail() : "Payment not yet visible in payment-service"
                );
            }
            case FAILED_REQUIRES_MANUAL_RETRY -> {
                log.error("PAYMENT_REFUND task {} for booking {} halted because payment-service refund is FAILED: {}",
                        task.id(), task.bookingId(), result.detail());
                transactionService.markRecoveryPermanentFailure(
                        task.id(),
                        task.lockedUntil(),
                        task.retryCount(),
                        result.detail() != null ? result.detail() : "Refund failed in payment-service"
                );
                incrementCounter("screenly.booking.payment.refund_failed", "reason", "provider_refund_failed");
            }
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
            log.error("PAYMENT_CONFIRM task {} for booking {} exhausted retries ({}) and is marked FAILED; "
                            + "scheduling durable PAYMENT_RECONCILE: {}",
                    task.id(), task.bookingId(), outcome.retryCount(), errorMessage);
            incrementCounter("screenly.booking.payment.confirm_failed", "reason", "retries_exhausted");
            transactionService.schedulePaymentReconcileAfterConfirmExhausted(task, errorMessage);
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
