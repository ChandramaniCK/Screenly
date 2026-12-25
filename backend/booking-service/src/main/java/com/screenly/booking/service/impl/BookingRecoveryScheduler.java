package com.screenly.booking.service.impl;

import com.screenly.booking.entity.RecoveryTaskType;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodically claims due durable SEAT_RELEASE, PAYMENT_CONFIRM, and PAYMENT_RECONCILE tasks
 * (and reclaims expired leases) in short transactions, executing Inventory HTTP calls outside database locks.
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "screenly.scheduling.enabled", matchIfMissing = true)
@RequiredArgsConstructor
public class BookingRecoveryScheduler {

    private final BookingTransactionService transactionService;
    private final SeatReleaseExecutor seatReleaseExecutor;
    private final PaymentConfirmationExecutor paymentConfirmationExecutor;

    @Value("${screenly.booking.recovery.batch-size:15}")
    private int batchSize = 15;

    @Value("${screenly.booking.recovery.lease-duration-ms:120000}")
    private long leaseDurationMs = 120000L;

    @Scheduled(fixedDelayString = "${screenly.booking.recovery.poll-interval-ms:5000}")
    public void processDueRecoveryTasks() {
        BookingTransactionService.RecoveryClaimBatch releaseBatch =
                transactionService.claimDueRecoveryTasks(batchSize, leaseDurationMs);
        if (releaseBatch != null) {
            logLeaseCounters(releaseBatch, RecoveryTaskType.SEAT_RELEASE);
            for (BookingTransactionService.ClaimedRecoveryTask task : releaseBatch.tasks()) {
                seatReleaseExecutor.executeClaimedRelease(task, task.bookingId().toString());
            }
        }

        BookingTransactionService.RecoveryClaimBatch confirmBatch =
                transactionService.claimDuePaymentTasks(RecoveryTaskType.PAYMENT_CONFIRM, batchSize, leaseDurationMs);
        if (confirmBatch != null) {
            logLeaseCounters(confirmBatch, RecoveryTaskType.PAYMENT_CONFIRM);
            for (BookingTransactionService.ClaimedRecoveryTask task : confirmBatch.tasks()) {
                paymentConfirmationExecutor.executeClaimedConfirmation(task, task.bookingId().toString(), false);
            }
        }

        BookingTransactionService.RecoveryClaimBatch reconcileBatch =
                transactionService.claimDuePaymentTasks(RecoveryTaskType.PAYMENT_RECONCILE, batchSize, leaseDurationMs);
        if (reconcileBatch != null) {
            logLeaseCounters(reconcileBatch, RecoveryTaskType.PAYMENT_RECONCILE);
            for (BookingTransactionService.ClaimedRecoveryTask task : reconcileBatch.tasks()) {
                paymentConfirmationExecutor.executeClaimedReconciliation(task, task.bookingId().toString());
            }
        }

        BookingTransactionService.RecoveryClaimBatch refundBatch =
                transactionService.claimDuePaymentTasks(RecoveryTaskType.PAYMENT_REFUND, batchSize, leaseDurationMs);
        if (refundBatch != null) {
            logLeaseCounters(refundBatch, RecoveryTaskType.PAYMENT_REFUND);
            for (BookingTransactionService.ClaimedRecoveryTask task : refundBatch.tasks()) {
                paymentConfirmationExecutor.executeClaimedPaymentRefund(task, task.bookingId().toString());
            }
        }
    }

    private void logLeaseCounters(BookingTransactionService.RecoveryClaimBatch batch, RecoveryTaskType type) {
        if (batch == null) {
            return;
        }
        if (batch.expiredLeaseFailures() > 0) {
            log.error("Marked {} {} recovery task(s) FAILED after lease expiry exhaustion",
                    batch.expiredLeaseFailures(), type);
            seatReleaseExecutor.recordLeaseExpiryFailures(batch.expiredLeaseFailures());
        }
        if (batch.expiredLeaseRequeued() > 0) {
            log.warn("Requeued {} {} recovery task(s) after PROCESSING lease expiry",
                    batch.expiredLeaseRequeued(), type);
        }
    }
}
