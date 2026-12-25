package com.screenly.payment.repository;

import com.screenly.payment.entity.Payment;
import com.screenly.payment.entity.PaymentStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface PaymentRepository extends JpaRepository<Payment, UUID> {

    Optional<Payment> findByBookingId(UUID bookingId);

    Optional<Payment> findByUserIdAndIdempotencyKey(UUID userId, String idempotencyKey);

    Optional<Payment> findByProviderPaymentId(String providerPaymentId);

    Page<Payment> findAllByUserId(UUID userId, Pageable pageable);

    @Query(value = "SELECT * FROM payments WHERE id = :id FOR UPDATE", nativeQuery = true)
    Optional<Payment> findForUpdateById(@Param("id") UUID id);

    @Query(value = "SELECT * FROM payments WHERE booking_id = :bookingId FOR UPDATE", nativeQuery = true)
    Optional<Payment> findForUpdateByBookingId(@Param("bookingId") UUID bookingId);

    @Query(value = """
            SELECT * FROM payments
            WHERE status IN ('INITIATED', 'PROCESSING')
              AND locked_until IS NOT NULL
              AND locked_until < :now
              AND reconcile_attempts + 1 >= max_reconcile_attempts
            ORDER BY locked_until ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Payment> claimExpiredReconcileLeasesAtMaxAttempts(
            @Param("now") Instant now,
            @Param("batchSize") int batchSize
    );

    @Modifying
    @Query("""
            UPDATE Payment p
            SET p.lockedUntil = null,
                p.reconcileAttempts = p.reconcileAttempts + 1,
                p.nextReconcileAt = :now,
                p.lastError = 'Payment reconciliation lease expired; requeued',
                p.updatedAt = :now
            WHERE p.status IN (com.screenly.payment.entity.PaymentStatus.INITIATED, com.screenly.payment.entity.PaymentStatus.PROCESSING)
              AND p.lockedUntil IS NOT NULL
              AND p.lockedUntil < :now
              AND p.reconcileAttempts + 1 < p.maxReconcileAttempts
            """)
    int requeueExpiredReconcileLeases(@Param("now") Instant now);

    @Query(value = """
            SELECT * FROM payments
            WHERE status IN ('INITIATED', 'PROCESSING')
              AND next_reconcile_at IS NOT NULL
              AND next_reconcile_at <= :now
              AND locked_until IS NULL
            ORDER BY next_reconcile_at ASC, created_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Payment> claimDueReconciliationBatch(@Param("now") Instant now, @Param("batchSize") int batchSize);

    @Modifying
    @Query("""
            UPDATE Payment p
            SET p.status = :nextStatus,
                p.reconcileAttempts = :attempts,
                p.nextReconcileAt = :nextReconcileAt,
                p.lockedUntil = null,
                p.lastError = :lastError,
                p.failureReason = :failureReason,
                p.failedAt = :failedAt,
                p.updatedAt = :now
            WHERE p.id = :id
              AND p.status IN (com.screenly.payment.entity.PaymentStatus.INITIATED, com.screenly.payment.entity.PaymentStatus.PROCESSING)
              AND p.lockedUntil = :expectedLockedUntil
            """)
    int updateReconcileRetryOrFailIfOwned(
            @Param("id") UUID id,
            @Param("expectedLockedUntil") Instant expectedLockedUntil,
            @Param("nextStatus") PaymentStatus nextStatus,
            @Param("attempts") int attempts,
            @Param("nextReconcileAt") Instant nextReconcileAt,
            @Param("lastError") String lastError,
            @Param("failureReason") String failureReason,
            @Param("failedAt") Instant failedAt,
            @Param("now") Instant now
    );
}
