package com.screenly.booking.repository;

import com.screenly.booking.entity.BookingRecoveryTask;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.entity.RecoveryTaskType;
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

public interface BookingRecoveryTaskRepository extends JpaRepository<BookingRecoveryTask, UUID> {

    Optional<BookingRecoveryTask> findByBookingIdAndTaskType(UUID bookingId, RecoveryTaskType taskType);

    List<BookingRecoveryTask> findByStatusOrderByNextAttemptAtAsc(RecoveryTaskStatus status, Pageable pageable);

    List<BookingRecoveryTask> findByTaskTypeAndStatusOrderByNextAttemptAtAsc(
            RecoveryTaskType taskType,
            RecoveryTaskStatus status,
            Pageable pageable
    );

    Page<BookingRecoveryTask> findByStatusAndNextAttemptAtLessThanEqualOrderByNextAttemptAtAsc(
            RecoveryTaskStatus status,
            Instant cutoff,
            Pageable pageable
    );

    /**
     * Inserts a durable recovery task idempotently under the unique (booking_id, task_type) constraint.
     * Requires an active database transaction.
     */
    @Modifying
    @Query(value = """
            INSERT INTO booking_recovery_tasks (
                id, booking_id, task_type, idempotency_key, reason, status,
                retry_count, max_retries, next_attempt_at, created_at, updated_at
            ) VALUES (
                :id, :bookingId, :taskType, :idempotencyKey, :reason, :status,
                0, :maxRetries, :now, :now, :now
            )
            ON CONFLICT (booking_id, task_type) DO NOTHING
            """, nativeQuery = true)
    int insertTaskIfAbsent(
            @Param("id") UUID id,
            @Param("bookingId") UUID bookingId,
            @Param("taskType") String taskType,
            @Param("idempotencyKey") String idempotencyKey,
            @Param("reason") String reason,
            @Param("status") String status,
            @Param("maxRetries") int maxRetries,
            @Param("now") Instant now
    );

    /**
     * Claims due PENDING recovery tasks of a specific task_type on PostgreSQL using FOR UPDATE SKIP LOCKED.
     * Requires an active database transaction.
     */
    @Query(value = """
            SELECT * FROM booking_recovery_tasks
            WHERE task_type = :taskType
              AND status = 'PENDING'
              AND next_attempt_at <= :now
            ORDER BY next_attempt_at ASC, created_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<BookingRecoveryTask> claimDuePendingBatch(
            @Param("taskType") String taskType,
            @Param("now") Instant now,
            @Param("batchSize") int batchSize
    );

    /**
     * Marks expired PROCESSING leases FAILED for a specific task type when retry exhaustion is reached.
     * Requires an active database transaction.
     */
    @Modifying
    @Query("""
            UPDATE BookingRecoveryTask t
            SET t.status = com.screenly.booking.entity.RecoveryTaskStatus.FAILED,
                t.lockedUntil = null,
                t.retryCount = t.retryCount + 1,
                t.lastAttemptAt = :now,
                t.lastError = 'Processing lease expired after max retries',
                t.updatedAt = :now
            WHERE t.taskType = :taskType
              AND t.status = com.screenly.booking.entity.RecoveryTaskStatus.PROCESSING
              AND t.lockedUntil < :now
              AND t.retryCount + 1 >= t.maxRetries
            """)
    int failExpiredLeasesAtMaxRetries(@Param("taskType") RecoveryTaskType taskType, @Param("now") Instant now);

    /**
     * Requeues expired PROCESSING leases for a specific task type with remaining retry budget to PENDING.
     * Requires an active database transaction.
     */
    @Modifying
    @Query("""
            UPDATE BookingRecoveryTask t
            SET t.status = com.screenly.booking.entity.RecoveryTaskStatus.PENDING,
                t.lockedUntil = null,
                t.retryCount = t.retryCount + 1,
                t.nextAttemptAt = :now,
                t.lastAttemptAt = :now,
                t.lastError = 'Processing lease expired; requeued',
                t.updatedAt = :now
            WHERE t.taskType = :taskType
              AND t.status = com.screenly.booking.entity.RecoveryTaskStatus.PROCESSING
              AND t.lockedUntil < :now
              AND t.retryCount + 1 < t.maxRetries
            """)
    int requeueExpiredLeases(@Param("taskType") RecoveryTaskType taskType, @Param("now") Instant now);

    /**
     * Marks a task SUCCEEDED only if it is still PROCESSING and owned by the expected lease timestamp.
     * Requires an active database transaction.
     */
    @Modifying
    @Query("""
            UPDATE BookingRecoveryTask t
            SET t.status = com.screenly.booking.entity.RecoveryTaskStatus.SUCCEEDED,
                t.lockedUntil = null,
                t.lastAttemptAt = :attemptedAt,
                t.lastError = null,
                t.updatedAt = :attemptedAt
            WHERE t.id = :id
              AND t.status = com.screenly.booking.entity.RecoveryTaskStatus.PROCESSING
              AND t.lockedUntil = :expectedLockedUntil
            """)
    int markSucceededIfProcessingOwned(
            @Param("id") UUID id,
            @Param("expectedLockedUntil") Instant expectedLockedUntil,
            @Param("attemptedAt") Instant attemptedAt
    );

    /**
     * Marks a reconciliation task SUCCEEDED while preserving an informative audit note in lastError.
     */
    @Modifying
    @Query("""
            UPDATE BookingRecoveryTask t
            SET t.status = com.screenly.booking.entity.RecoveryTaskStatus.SUCCEEDED,
                t.lockedUntil = null,
                t.lastAttemptAt = :attemptedAt,
                t.lastError = :auditNote,
                t.updatedAt = :attemptedAt
            WHERE t.id = :id
              AND t.status = com.screenly.booking.entity.RecoveryTaskStatus.PROCESSING
              AND t.lockedUntil = :expectedLockedUntil
            """)
    int markReconcileCompletedIfProcessingOwned(
            @Param("id") UUID id,
            @Param("expectedLockedUntil") Instant expectedLockedUntil,
            @Param("attemptedAt") Instant attemptedAt,
            @Param("auditNote") String auditNote
    );

    /**
     * Updates retry/failure state only if the task is still PROCESSING and owned by the expected lease timestamp.
     * Requires an active database transaction.
     */
    @Modifying
    @Query("""
            UPDATE BookingRecoveryTask t
            SET t.status = :nextStatus,
                t.retryCount = :retryCount,
                t.nextAttemptAt = :nextAttemptAt,
                t.lockedUntil = null,
                t.lastAttemptAt = :attemptedAt,
                t.lastError = :lastError,
                t.updatedAt = :attemptedAt
            WHERE t.id = :id
              AND t.status = com.screenly.booking.entity.RecoveryTaskStatus.PROCESSING
              AND t.lockedUntil = :expectedLockedUntil
            """)
    int markAttemptFailedIfProcessingOwned(
            @Param("id") UUID id,
            @Param("expectedLockedUntil") Instant expectedLockedUntil,
            @Param("nextStatus") RecoveryTaskStatus nextStatus,
            @Param("retryCount") int retryCount,
            @Param("nextAttemptAt") Instant nextAttemptAt,
            @Param("attemptedAt") Instant attemptedAt,
            @Param("lastError") String lastError
    );
}
