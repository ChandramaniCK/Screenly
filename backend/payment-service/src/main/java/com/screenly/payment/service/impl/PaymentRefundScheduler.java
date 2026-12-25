package com.screenly.payment.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodically claims due PENDING refunds (and reclaims expired leases) in short transactions,
 * invoking the external payment provider outside PostgreSQL locks.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentRefundScheduler {

    private final PaymentTransactionService transactionService;
    private final RefundExecutor refundExecutor;

    @Value("${screenly.payment.refund.batch-size:15}")
    private int batchSize = 15;

    @Value("${screenly.payment.refund.lease-duration-ms:120000}")
    private long leaseDurationMs = 120000L;

    @Scheduled(fixedDelayString = "${screenly.payment.refund.poll-interval-ms:5000}")
    public void processDueRefunds() {
        PaymentTransactionService.RefundClaimBatch batch =
                transactionService.claimDueRefundBatch(batchSize, leaseDurationMs);
        if (batch == null) {
            return;
        }
        if (batch.expiredLeaseFailures() > 0) {
            log.error("Marked {} refund(s) FAILED after lease expiry exhaustion", batch.expiredLeaseFailures());
            refundExecutor.recordLeaseExpiryFailures(batch.expiredLeaseFailures());
        }
        if (batch.expiredLeaseRequeued() > 0) {
            log.warn("Requeued {} refund(s) with expired PROCESSING leases", batch.expiredLeaseRequeued());
        }
        for (PaymentTransactionService.ClaimedRefundTask task : batch.refunds()) {
            refundExecutor.executeClaimedRefund(task, task.bookingId().toString());
        }
    }
}
