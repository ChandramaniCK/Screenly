package com.screenly.inventory.service.impl;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodic sweeper releasing expired PostgreSQL seat holds and cleaning transient Redis lock keys.
 */
@Component
@ConditionalOnProperty(name = "screenly.scheduling.enabled", matchIfMissing = true)
@RequiredArgsConstructor
public class SeatReservationExpirationScheduler {

    private final SeatReservationExpirationExecutor expirationExecutor;

    @Value("${screenly.inventory.expiry-batch-size:50}")
    private int expiryBatchSize = 50;

    @Scheduled(fixedDelayString = "${screenly.inventory.expiry-poll-interval-ms:10000}")
    public void expireOverdueReservations() {
        int processed;
        do {
            processed = expirationExecutor.processDueExpirations(expiryBatchSize);
        } while (processed >= Math.max(expiryBatchSize, 1));
    }
}
