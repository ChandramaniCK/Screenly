package com.screenly.booking.repository;

import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingStatus;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface BookingRepository extends JpaRepository<Booking, UUID> {

    @EntityGraph(attributePaths = {"seats"})
    Optional<Booking> findWithSeatsById(UUID id);

    @Query(value = "SELECT * FROM bookings WHERE id = :id FOR UPDATE", nativeQuery = true)
    Optional<Booking> findForUpdateById(@Param("id") UUID id);

    @EntityGraph(attributePaths = {"seats"})
    Optional<Booking> findWithSeatsByIdAndUserId(UUID id, UUID userId);

    @EntityGraph(attributePaths = {"seats"})
    Optional<Booking> findWithSeatsByBookingReference(String bookingReference);

    @EntityGraph(attributePaths = {"seats"})
    Optional<Booking> findWithSeatsByUserIdAndIdempotencyKey(UUID userId, String idempotencyKey);

    boolean existsByBookingReference(String bookingReference);

    long countByUserIdAndStatusIn(UUID userId, Collection<BookingStatus> statuses);

    Page<Booking> findAllByUserId(UUID userId, Pageable pageable);

    Page<Booking> findAllByUserIdOrderByCreatedAtDesc(UUID userId, Pageable pageable);

    List<Booking> findAllByShowIdOrderByCreatedAtDesc(UUID showId);

    List<Booking> findAllByStatusInAndExpiresAtBefore(Collection<BookingStatus> statuses, Instant cutoff);

    Page<Booking> findByStatusInAndExpiresAtBeforeOrderByExpiresAtAsc(
            Collection<BookingStatus> statuses,
            Instant cutoff,
            Pageable pageable
    );

    /**
     * Claims bounded overdue bookings safely across concurrent instances using FOR UPDATE SKIP LOCKED.
     * Requires an active database transaction.
     */
    @Query(value = """
            SELECT * FROM bookings
            WHERE status IN ('PENDING_SEAT_LOCK', 'AWAITING_PAYMENT')
              AND expires_at < :cutoff
            ORDER BY expires_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Booking> claimOverdueBookings(@Param("cutoff") Instant cutoff, @Param("batchSize") int batchSize);

    /**
     * Claims bounded stale PENDING_SEAT_LOCK bookings without an existing STALE_LOCK_RECONCILE task.
     * Requires an active database transaction.
     */
    @Query(value = """
            SELECT b.* FROM bookings b
            WHERE b.status = 'PENDING_SEAT_LOCK'
              AND b.created_at <= :staleBefore
              AND NOT EXISTS (
                  SELECT 1 FROM booking_recovery_tasks t
                  WHERE t.booking_id = b.id
                    AND t.task_type = 'STALE_LOCK_RECONCILE'
              )
            ORDER BY b.created_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Booking> claimStalePendingLockBookings(@Param("staleBefore") Instant staleBefore, @Param("batchSize") int batchSize);
}
