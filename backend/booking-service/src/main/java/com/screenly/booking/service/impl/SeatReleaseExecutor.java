package com.screenly.booking.service.impl;

import com.screenly.booking.client.SeatInventoryClient;
import com.screenly.booking.client.SeatReleaseOutcome;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.UUID;

/**
 * Executes leased seat-release HTTP calls outside database transactions and updates task state
 * strictly via lease-owned conditional database updates.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SeatReleaseExecutor {

    private final BookingTransactionService transactionService;
    private final SeatInventoryClient seatInventoryClient;
    private final ObjectProvider<MeterRegistry> meterRegistryProvider;

    @Value("${screenly.booking.recovery.lease-duration-ms:120000}")
    private long leaseDurationMs = 120000L;

    @Value("${screenly.booking.recovery.initial-backoff-ms:5000}")
    private long initialBackoffMs = 5000L;

    @Value("${screenly.booking.recovery.max-backoff-ms:120000}")
    private long maxBackoffMs = 120000L;

    public void executeImmediateRelease(UUID bookingId, String correlationId) {
        Optional<BookingTransactionService.ClaimedRecoveryTask> claimed =
                transactionService.claimSingleSeatReleaseTask(bookingId, leaseDurationMs);
        claimed.ifPresent(task -> executeClaimedRelease(task, correlationId));
    }

    public void executeClaimedRelease(BookingTransactionService.ClaimedRecoveryTask task, String correlationId) {
        try {
            SeatReleaseOutcome outcome = seatInventoryClient.releaseSeatsWithOutcome(
                    task.bookingId(),
                    task.reason(),
                    task.idempotencyKey(),
                    correlationId
            );
            boolean updated = transactionService.markRecoverySucceeded(task.id(), task.lockedUntil());
            if (!updated) {
                log.warn("Lost lease ownership on recovery task {} for booking {} before marking SUCCEEDED ({})",
                        task.id(), task.bookingId(), outcome);
            }
        } catch (ConflictException ex) {
            boolean updated = transactionService.markRecoveryPermanentFailure(
                    task.id(),
                    task.lockedUntil(),
                    task.retryCount(),
                    ex.getMessage()
            );
            if (updated) {
                log.error("Permanent confirmed conflict releasing seats for booking {} (task {}): {}",
                        task.bookingId(), task.id(), ex.getMessage());
                incrementFailureMetric("CONFIRMED_CONFLICT", 1);
            }
        } catch (BadRequestException ex) {
            boolean updated = transactionService.markRecoveryPermanentFailure(
                    task.id(),
                    task.lockedUntil(),
                    task.retryCount(),
                    ex.getMessage()
            );
            if (updated) {
                log.error("Non-retryable validation error releasing seats for booking {} (task {}): {}",
                        task.bookingId(), task.id(), ex.getMessage());
                incrementFailureMetric("INVALID_REQUEST", 1);
            }
        } catch (DownstreamServiceException ex) {
            handleRetryableFailure(task, ex.getMessage());
        } catch (RuntimeException ex) {
            handleRetryableFailure(task, ex.getMessage());
        }
    }

    public void recordLeaseExpiryFailures(int count) {
        if (count > 0) {
            incrementFailureMetric("LEASE_EXPIRED", count);
        }
    }

    private void handleRetryableFailure(BookingTransactionService.ClaimedRecoveryTask task, String message) {
        BookingTransactionService.RecoveryAttemptOutcome outcome = transactionService.markRecoveryRetryOrExhausted(
                task,
                initialBackoffMs,
                maxBackoffMs,
                message
        );
        if (!outcome.updated()) {
            log.warn("Lost lease ownership on recovery task {} for booking {} before recording failure",
                    task.id(), task.bookingId());
            return;
        }
        if (outcome.nextStatus() == RecoveryTaskStatus.FAILED) {
            log.error("Seat release recovery task {} for booking {} exhausted retries ({}) and is marked FAILED: {}",
                    task.id(), task.bookingId(), outcome.retryCount(), message);
            incrementFailureMetric("RETRIES_EXHAUSTED", 1);
        } else {
            log.warn("Seat release failed for booking {} (task {} attempt {}/{}); next retry at {}: {}",
                    task.bookingId(), task.id(), outcome.retryCount(), task.maxRetries(),
                    outcome.nextAttemptAt(), message);
        }
    }

    private void incrementFailureMetric(String reason, double amount) {
        MeterRegistry registry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        if (registry != null) {
            Counter.builder("screenly.booking.recovery.failed")
                    .description("Total durable booking recovery tasks marked permanently FAILED")
                    .tag("task_type", "SEAT_RELEASE")
                    .tag("reason", reason)
                    .register(registry)
                    .increment(amount);
        }
    }
}
