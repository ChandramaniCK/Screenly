package com.screenly.booking.repository;

import com.screenly.booking.entity.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {

    boolean existsByEventId(UUID eventId);

    List<ProcessedEvent> findByBookingIdOrderByProcessedAtAsc(UUID bookingId);

    @Modifying
    @Query(value = """
            INSERT INTO processed_events (event_id, event_type, booking_id, processed_at)
            VALUES (:eventId, :eventType, :bookingId, :processedAt)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("eventId") UUID eventId,
            @Param("eventType") String eventType,
            @Param("bookingId") UUID bookingId,
            @Param("processedAt") Instant processedAt
    );

    default int insertIfAbsent(UUID eventId, String eventType, Instant processedAt) {
        return insertIfAbsent(eventId, eventType, null, processedAt);
    }
}
