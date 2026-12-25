package com.screenly.payment.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodically claims stale INITIATED / PROCESSING payments (and reclaims expired leases)
 * to verify uncertain provider outcomes and complete crashed payment workflows.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentReconciliationScheduler {

    private final PaymentTransactionService transactionService;
    private final PaymentReconciliationExecutor reconciliationExecutor;

    @Value("${screenly.payment.reconcile.batch-size:15}")
    private int batchSize = 15;

    @Value("${screenly.payment.reconcile.lease-duration-ms:120000}")
    private long leaseDurationMs = 120000L;

    @Value("${screenly.payment.reconcile.initial-backoff-ms:5000}")
    private long initialBackoffMs = 5000L;

    @Value("${screenly.payment.reconcile.max-backoff-ms:120000}")
    private long maxBackoffMs = 120000L;

    @Scheduled(fixedDelayString = "${screenly.payment.reconcile.poll-interval-ms:5000}")
    public void reconcileStalePayments() {
        PaymentTransactionService.PaymentReconcileClaimBatch batch =
                transactionService.claimDuePaymentReconciliationBatch(
                        batchSize,
                        leaseDurationMs,
                        initialBackoffMs,
                        maxBackoffMs
                );
        if (batch == null) {
            return;
        }
        if (batch.expiredLeaseFailures() > 0) {
            log.error("Failed {} stale payment(s) after reconciliation lease exhaustion", batch.expiredLeaseFailures());
        }
        if (batch.expiredLeaseRequeued() > 0) {
            log.warn("Requeued {} payment(s) with expired reconciliation leases", batch.expiredLeaseRequeued());
        }
        for (PaymentTransactionService.ClaimedPaymentReconcile claimed : batch.payments()) {
            reconciliationExecutor.executeClaimedReconciliation(claimed, claimed.bookingId().toString());
        }
    }
}
