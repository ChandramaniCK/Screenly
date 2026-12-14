package com.screenly.booking.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodically claims due durable SEAT_RELEASE recovery tasks (and reclaims expired leases)
 * in short transactions, executing Inventory release HTTP calls outside database locks.
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "screenly.scheduling.enabled", matchIfMissing = true)
@RequiredArgsConstructor
public class BookingRecoveryScheduler {

    private final BookingTransactionService transactionService;
    private final SeatReleaseExecutor seatReleaseExecutor;

    @Value("${screenly.booking.recovery.batch-size:15}")
    private int batchSize = 15;

    @Value("${screenly.booking.recovery.lease-duration-ms:120000}")
    private long leaseDurationMs = 120000L;

    @Scheduled(fixedDelayString = "${screenly.booking.recovery.poll-interval-ms:5000}")
    public void processDueRecoveryTasks() {
        BookingTransactionService.RecoveryClaimBatch batch =
                transactionService.claimDueRecoveryTasks(batchSize, leaseDurationMs);

        if (batch.expiredLeaseFailures() > 0) {
            log.error("Marked {} booking recovery task(s) FAILED after lease expiry exhaustion",
                    batch.expiredLeaseFailures());
            seatReleaseExecutor.recordLeaseExpiryFailures(batch.expiredLeaseFailures());
        }
        if (batch.expiredLeaseRequeued() > 0) {
            log.warn("Requeued {} booking recovery task(s) after PROCESSING lease expiry",
                    batch.expiredLeaseRequeued());
        }

        for (BookingTransactionService.ClaimedRecoveryTask task : batch.tasks()) {
            seatReleaseExecutor.executeClaimedRelease(task, task.bookingId().toString());
        }
    }
}
