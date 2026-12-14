package com.screenly.booking.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodically discovers stale PENDING_SEAT_LOCK bookings using SKIP LOCKED and processes
 * durable STALE_LOCK_RECONCILE tasks across short Claim -> Outside-TX Lookup -> Lease-Gated TX2 cycles.
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "screenly.scheduling.enabled", matchIfMissing = true)
@RequiredArgsConstructor
public class BookingStaleLockScheduler {

    private final BookingTransactionService transactionService;
    private final BookingReconciliationExecutor reconciliationExecutor;

    @Value("${screenly.booking.reconciliation.stale-threshold-ms:20000}")
    private long staleThresholdMs = 20000L;

    @Value("${screenly.booking.reconciliation.discovery-batch-size:25}")
    private int discoveryBatchSize = 25;

    @Value("${screenly.booking.reconciliation.batch-size:15}")
    private int batchSize = 15;

    @Value("${screenly.booking.reconciliation.max-retries:8}")
    private int maxRetries = 8;

    @Value("${screenly.booking.reconciliation.lease-duration-ms:120000}")
    private long leaseDurationMs = 120000L;

    @Scheduled(fixedDelayString = "${screenly.booking.reconciliation.poll-interval-ms:5000}")
    public void reconcileStaleBookings() {
        int discovered = transactionService.discoverStalePendingLockBookings(
                staleThresholdMs,
                discoveryBatchSize,
                maxRetries
        );
        if (discovered > 0) {
            log.info("Enqueued {} stale PENDING_SEAT_LOCK reconciliation task(s)", discovered);
        }
        reconciliationExecutor.processDueReconciliationBatch(batchSize, leaseDurationMs);
    }
}
