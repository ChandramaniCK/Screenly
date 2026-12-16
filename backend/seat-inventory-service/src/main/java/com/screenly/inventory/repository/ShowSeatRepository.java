package com.screenly.inventory.repository;

import com.screenly.inventory.entity.SeatStatus;
import com.screenly.inventory.entity.ShowSeat;
import jakarta.persistence.LockModeType;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Lock;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface ShowSeatRepository extends JpaRepository<ShowSeat, UUID> {

    List<ShowSeat> findAllByShowShowIdOrderByRowLabelAscColumnNumberAsc(UUID showId);

    List<ShowSeat> findAllByShowShowIdOrderByRowLabelAscColumnNumberAscSeatNumberAsc(UUID showId);

    Optional<ShowSeat> findByShowShowIdAndSeatNumber(UUID showId, String seatNumber);

    List<ShowSeat> findAllByShowShowIdAndSeatNumberInOrderBySeatNumberAsc(UUID showId, Collection<String> seatNumbers);

    List<ShowSeat> findAllByActiveReservationId(UUID reservationId);

    List<ShowSeat> findAllByStatusAndLockExpiresAtBeforeOrderByLockExpiresAtAsc(SeatStatus status, Instant cutoff);

    long countByShowShowIdAndStatus(UUID showId, SeatStatus status);

    boolean existsByShowShowId(UUID showId);

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            SELECT s FROM ShowSeat s
            WHERE s.show.showId = :showId
              AND s.seatNumber IN :seatNumbers
            ORDER BY s.seatNumber ASC
            """)
    List<ShowSeat> findAllForUpdateByShowAndSeatNumbers(
            @Param("showId") UUID showId,
            @Param("seatNumbers") Collection<String> seatNumbers
    );

    @Lock(LockModeType.PESSIMISTIC_WRITE)
    @Query("""
            SELECT s FROM ShowSeat s
            WHERE s.activeReservation.id = :reservationId
            ORDER BY s.seatNumber ASC
            """)
    List<ShowSeat> findAllForUpdateByActiveReservationId(@Param("reservationId") UUID reservationId);
}
