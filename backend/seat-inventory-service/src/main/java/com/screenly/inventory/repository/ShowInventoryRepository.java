package com.screenly.inventory.repository;

import com.screenly.inventory.entity.ShowInventory;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.UUID;

public interface ShowInventoryRepository extends JpaRepository<ShowInventory, UUID> {

    @Modifying
    @Query(value = """
            INSERT INTO show_inventories (
                show_id, event_id, screen_id, show_start_time, total_seats, status, version, created_at, updated_at
            )
            VALUES (
                :showId, :eventId, :screenId, :showStartTime, :totalSeats, :status, 0, :createdAt, :updatedAt
            )
            ON CONFLICT (show_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("showId") UUID showId,
            @Param("eventId") UUID eventId,
            @Param("screenId") UUID screenId,
            @Param("showStartTime") Instant showStartTime,
            @Param("totalSeats") int totalSeats,
            @Param("status") String status,
            @Param("createdAt") Instant createdAt,
            @Param("updatedAt") Instant updatedAt
    );

    @Modifying
    @Query(value = """
            INSERT INTO show_inventories (
                show_id, event_id, screen_id, show_start_time, total_seats, status, version, created_at, updated_at
            )
            VALUES (
                :showId, :eventId, :screenId, :showStartTime, :totalSeats, 'CANCELLED', 0, :createdAt, :updatedAt
            )
            ON CONFLICT (show_id) DO UPDATE
            SET status = 'CANCELLED',
                updated_at = EXCLUDED.updated_at,
                version = show_inventories.version + 1
            """, nativeQuery = true)
    int upsertCancelled(
            @Param("showId") UUID showId,
            @Param("eventId") UUID eventId,
            @Param("screenId") UUID screenId,
            @Param("showStartTime") Instant showStartTime,
            @Param("totalSeats") int totalSeats,
            @Param("createdAt") Instant createdAt,
            @Param("updatedAt") Instant updatedAt
    );
}
