package com.screenly.inventory.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Coordinates transactional expiration of overdue seat holds followed by best-effort Redis lock cleanup.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeatReservationExpirationExecutor {

    private final SeatReservationTransactionService transactionService;
    private final RedisSeatLockService redisSeatLockService;

    public int processDueExpirations(int batchSize) {
        List<SeatReservationTransactionService.ExpiredReservationResult> expired =
                transactionService.expireOverdueBatch(batchSize);
        for (SeatReservationTransactionService.ExpiredReservationResult item : expired) {
            redisSeatLockService.releaseLocksIfOwned(item.showId(), item.seatNumbers(), item.bookingId());
        }
        if (!expired.isEmpty()) {
            log.info("Expired {} overdue seat reservation(s)", expired.size());
        }
        return expired.size();
    }
}
