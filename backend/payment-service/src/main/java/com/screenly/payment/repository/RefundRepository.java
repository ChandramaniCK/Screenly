package com.screenly.payment.repository;

import com.screenly.payment.entity.Refund;
import com.screenly.payment.entity.RefundStatus;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface RefundRepository extends JpaRepository<Refund, UUID> {

    Optional<Refund> findByBookingId(UUID bookingId);

    Optional<Refund> findByPaymentId(UUID paymentId);

    List<Refund> findByPaymentIdIn(Collection<UUID> paymentIds);

    @Query(value = "SELECT * FROM refunds WHERE id = :id FOR UPDATE", nativeQuery = true)
    Optional<Refund> findForUpdateById(@Param("id") UUID id);

    @Query(value = "SELECT * FROM refunds WHERE booking_id = :bookingId FOR UPDATE", nativeQuery = true)
    Optional<Refund> findForUpdateByBookingId(@Param("bookingId") UUID bookingId);

    @Modifying
    @Query(value = """
            INSERT INTO refunds (
                id, payment_id, booking_id, user_id, idempotency_key,
                amount, currency, status, reason, trigger_event_id, trigger_event_type,
                provider_name, retry_count, max_retries, next_attempt_at, version, created_at, updated_at
            ) VALUES (
                :id, :paymentId, :bookingId, :userId, :idempotencyKey,
                :amount, :currency, 'PENDING', :reason, :triggerEventId, :triggerEventType,
                :providerName, 0, :maxRetries, :now, 0, :now, :now
            )
            ON CONFLICT (booking_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("id") UUID id,
            @Param("paymentId") UUID paymentId,
            @Param("bookingId") UUID bookingId,
            @Param("userId") UUID userId,
            @Param("idempotencyKey") String idempotencyKey,
            @Param("amount") BigDecimal amount,
            @Param("currency") String currency,
            @Param("reason") String reason,
            @Param("triggerEventId") UUID triggerEventId,
            @Param("triggerEventType") String triggerEventType,
            @Param("providerName") String providerName,
            @Param("maxRetries") int maxRetries,
            @Param("now") Instant now
    );

    @Query(value = """
            SELECT * FROM refunds
            WHERE status = 'PENDING'
              AND next_attempt_at <= :now
            ORDER BY next_attempt_at ASC, created_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Refund> claimDuePendingBatch(@Param("now") Instant now, @Param("batchSize") int batchSize);

    @Query(value = """
            SELECT * FROM refunds
            WHERE status = 'PROCESSING'
              AND locked_until IS NOT NULL
              AND locked_until < :now
              AND retry_count + 1 >= max_retries
            ORDER BY locked_until ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Refund> claimExpiredLeasesAtMaxRetriesBatch(@Param("now") Instant now, @Param("batchSize") int batchSize);

    @Modifying
    @Query("""
            UPDATE Refund r
            SET r.status = com.screenly.payment.entity.RefundStatus.FAILED,
                r.lockedUntil = null,
                r.retryCount = r.retryCount + 1,
                r.lastAttemptAt = :now,
                r.lastError = 'Refund processing lease expired after max retries',
                r.updatedAt = :now
            WHERE r.status = com.screenly.payment.entity.RefundStatus.PROCESSING
              AND r.lockedUntil < :now
              AND r.retryCount + 1 >= r.maxRetries
            """)
    int failExpiredLeasesAtMaxRetries(@Param("now") Instant now);

    @Modifying
    @Query("""
            UPDATE Refund r
            SET r.status = com.screenly.payment.entity.RefundStatus.PENDING,
                r.lockedUntil = null,
                r.retryCount = r.retryCount + 1,
                r.nextAttemptAt = :now,
                r.lastAttemptAt = :now,
                r.lastError = 'Refund processing lease expired; requeued',
                r.updatedAt = :now
            WHERE r.status = com.screenly.payment.entity.RefundStatus.PROCESSING
              AND r.lockedUntil < :now
              AND r.retryCount + 1 < r.maxRetries
            """)
    int requeueExpiredLeases(@Param("now") Instant now);

    @Modifying
    @Query("""
            UPDATE Refund r
            SET r.status = com.screenly.payment.entity.RefundStatus.SUCCEEDED,
                r.providerRefundId = :providerRefundId,
                r.refundReference = :refundReference,
                r.refundedAt = :now,
                r.lockedUntil = null,
                r.lastAttemptAt = :now,
                r.lastError = null,
                r.updatedAt = :now
            WHERE r.id = :id
              AND r.status = com.screenly.payment.entity.RefundStatus.PROCESSING
              AND r.lockedUntil = :expectedLockedUntil
            """)
    int markSucceededIfProcessingOwned(
            @Param("id") UUID id,
            @Param("expectedLockedUntil") Instant expectedLockedUntil,
            @Param("providerRefundId") String providerRefundId,
            @Param("refundReference") String refundReference,
            @Param("now") Instant now
    );

    @Modifying
    @Query("""
            UPDATE Refund r
            SET r.status = :nextStatus,
                r.retryCount = :retryCount,
                r.nextAttemptAt = :nextAttemptAt,
                r.lockedUntil = null,
                r.lastAttemptAt = :now,
                r.lastError = :lastError,
                r.updatedAt = :now
            WHERE r.id = :id
              AND r.status = com.screenly.payment.entity.RefundStatus.PROCESSING
              AND r.lockedUntil = :expectedLockedUntil
            """)
    int markRetryOrFailedIfProcessingOwned(
            @Param("id") UUID id,
            @Param("expectedLockedUntil") Instant expectedLockedUntil,
            @Param("nextStatus") RefundStatus nextStatus,
            @Param("retryCount") int retryCount,
            @Param("nextAttemptAt") Instant nextAttemptAt,
            @Param("now") Instant now,
            @Param("lastError") String lastError
    );
}
