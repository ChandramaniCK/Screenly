package com.screenly.inventory.repository;

import com.screenly.inventory.entity.ReservationStatus;
import com.screenly.inventory.entity.SeatReservation;
import jakarta.persistence.LockModeType;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.EntityGraph;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface SeatReservationRepository extends JpaRepository<SeatReservation, UUID> {

    Optional<SeatReservation> findByBookingId(UUID bookingId);

    @EntityGraph(attributePaths = "items")
    Optional<SeatReservation> findWithItemsByBookingId(UUID bookingId);

    Optional<SeatReservation> findByShowShowIdAndIdempotencyKey(UUID showId, String idempotencyKey);

    @EntityGraph(attributePaths = "items")
    Optional<SeatReservation> findWithItemsByShowShowIdAndIdempotencyKey(UUID showId, String idempotencyKey);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("SELECT r FROM SeatReservation r WHERE r.bookingId = :bookingId")
    Optional<SeatReservation> findForUpdateByBookingId(@Param("bookingId") UUID bookingId);

    List<SeatReservation> findAllByStatusAndExpiresAtBeforeOrderByExpiresAtAsc(
            ReservationStatus status,
            Instant cutoff,
            Pageable pageable
    );

    @Query(value = """
            SELECT * FROM seat_reservations
            WHERE status = 'RESERVED'
              AND expires_at < :cutoff
            ORDER BY expires_at ASC
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<SeatReservation> claimExpiredReservationsBatch(
            @Param("cutoff") Instant cutoff,
            @Param("batchSize") int batchSize
    );
}
