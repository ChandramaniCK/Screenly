package com.screenly.inventory.repository;

import com.screenly.inventory.entity.ProcessedEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {

    List<ProcessedEvent> findAllByBookingIdOrderByProcessedAtAsc(UUID bookingId);

    List<ProcessedEvent> findAllByShowIdOrderByProcessedAtAsc(UUID showId);

    @Modifying
    @Query(value = """
            INSERT INTO processed_events (event_id, event_type, booking_id, show_id, processed_at)
            VALUES (:eventId, :eventType, :bookingId, :showId, :processedAt)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("eventId") UUID eventId,
            @Param("eventType") String eventType,
            @Param("bookingId") UUID bookingId,
            @Param("showId") UUID showId,
            @Param("processedAt") Instant processedAt
    );
}
