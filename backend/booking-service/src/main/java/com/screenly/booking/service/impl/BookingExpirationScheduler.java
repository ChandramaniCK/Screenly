package com.screenly.booking.service.impl;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

/**
 * Periodically claims bounded batches of overdue bookings with SKIP LOCKED in a short transaction,
 * then executes idempotent Inventory seat releases outside database transactions.
 */
@Slf4j
@Component
@ConditionalOnProperty(name = "screenly.scheduling.enabled", matchIfMissing = true)
@RequiredArgsConstructor
public class BookingExpirationScheduler {

    private final BookingTransactionService transactionService;
    private final SeatReleaseExecutor seatReleaseExecutor;

    @Value("${screenly.booking.expiry-batch-size:50}")
    private int expiryBatchSize = 50;

    @Scheduled(fixedDelayString = "${screenly.booking.expiry-poll-interval-ms:10000}")
    public void expireOverdueBookings() {
        List<UUID> expiredIds = transactionService.expireOverdueBatch(expiryBatchSize);
        for (UUID bookingId : expiredIds) {
            try {
                seatReleaseExecutor.executeImmediateRelease(bookingId, bookingId.toString());
            } catch (Exception ex) {
                log.warn("Immediate seat release threw unexpected error for expired booking {}; durable recovery remains scheduled: {}",
                        bookingId, ex.getMessage());
            }
        }
    }
}
