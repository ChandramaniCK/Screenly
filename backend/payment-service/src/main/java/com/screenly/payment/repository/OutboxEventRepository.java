package com.screenly.payment.repository;

import com.screenly.payment.entity.OutboxEvent;
import com.screenly.payment.entity.OutboxStatus;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    List<OutboxEvent> findByStatusOrderByCreatedAtAsc(OutboxStatus status, Pageable pageable);

    Optional<OutboxEvent> findTopByAggregateTypeAndAggregateIdAndEventTypeOrderByCreatedAtDesc(
            String aggregateType,
            String aggregateId,
            String eventType
    );

    @Query(value = """
            SELECT * FROM outbox_events
            WHERE status = 'PENDING'
            ORDER BY created_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEvent> claimPendingBatch(@Param("batchSize") int batchSize);

    @Modifying
    @Query("""
            UPDATE OutboxEvent e
            SET e.status = com.screenly.payment.entity.OutboxStatus.FAILED,
                e.lockedUntil = null,
                e.retryCount = e.retryCount + 1,
                e.lastError = 'Processing lease expired after max retries'
            WHERE e.status = com.screenly.payment.entity.OutboxStatus.PROCESSING
              AND e.lockedUntil < :now
              AND e.retryCount + 1 >= :maxRetries
            """)
    int failExpiredLeasesAtMaxRetries(@Param("now") Instant now, @Param("maxRetries") int maxRetries);

    @Modifying
    @Query("""
            UPDATE OutboxEvent e
            SET e.status = com.screenly.payment.entity.OutboxStatus.PENDING,
                e.lockedUntil = null,
                e.retryCount = e.retryCount + 1,
                e.lastError = 'Processing lease expired; requeued'
            WHERE e.status = com.screenly.payment.entity.OutboxStatus.PROCESSING
              AND e.lockedUntil < :now
              AND e.retryCount + 1 < :maxRetries
            """)
    int requeueExpiredLeases(@Param("now") Instant now, @Param("maxRetries") int maxRetries);

    @Modifying
    @Query("""
            UPDATE OutboxEvent e
            SET e.status = com.screenly.payment.entity.OutboxStatus.PUBLISHED,
                e.publishedAt = :publishedAt,
                e.lockedUntil = null,
                e.lastError = null
            WHERE e.id = :id
              AND e.status = com.screenly.payment.entity.OutboxStatus.PROCESSING
              AND e.lockedUntil = :expectedLockedUntil
            """)
    int markPublishedIfProcessing(
            @Param("id") UUID id,
            @Param("expectedLockedUntil") Instant expectedLockedUntil,
            @Param("publishedAt") Instant publishedAt
    );

    @Modifying
    @Query("""
            UPDATE OutboxEvent e
            SET e.status = :nextStatus,
                e.retryCount = :retryCount,
                e.lockedUntil = null,
                e.lastError = :lastError
            WHERE e.id = :id
              AND e.status = com.screenly.payment.entity.OutboxStatus.PROCESSING
              AND e.lockedUntil = :expectedLockedUntil
            """)
    int markAttemptFailedIfProcessing(
            @Param("id") UUID id,
            @Param("expectedLockedUntil") Instant expectedLockedUntil,
            @Param("nextStatus") OutboxStatus nextStatus,
            @Param("retryCount") int retryCount,
            @Param("lastError") String lastError
    );
}
