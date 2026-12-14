package com.screenly.booking.repository;

import com.screenly.booking.entity.BookingSeat;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.Collection;
import java.util.List;
import java.util.UUID;

public interface BookingSeatRepository extends JpaRepository<BookingSeat, UUID> {

    List<BookingSeat> findAllByBookingIdOrderBySeatNumberAsc(UUID bookingId);

    @Query("""
            SELECT new com.screenly.booking.repository.BookingSeatProjection(
                s.booking.id, s.id, s.seatNumber, s.seatTier, s.price
            )
            FROM BookingSeat s
            WHERE s.booking.id IN :bookingIds
            ORDER BY s.booking.id ASC, s.seatNumber ASC
            """)
    List<BookingSeatProjection> findSeatProjectionsByBookingIds(@Param("bookingIds") Collection<UUID> bookingIds);
}
