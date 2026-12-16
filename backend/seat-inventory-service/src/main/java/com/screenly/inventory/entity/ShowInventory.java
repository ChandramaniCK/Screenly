package com.screenly.inventory.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/**
 * Lightweight inventory readiness header per show materialized from Event Catalog events.
 * Intentionally stores only inventory identifiers without duplicating catalog show details.
 */
@Entity
@Table(name = "show_inventories")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ShowInventory {

    @Id
    @Column(name = "show_id", nullable = false)
    private UUID showId;

    @Column(name = "event_id", nullable = false)
    private UUID eventId;

    @Column(name = "screen_id", nullable = false)
    private UUID screenId;

    @Column(name = "show_start_time", nullable = false)
    private Instant showStartTime;

    @Column(name = "total_seats", nullable = false)
    private int totalSeats;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private ShowInventoryStatus status;

    @Version
    @Column(nullable = false)
    private long version;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @PrePersist
    void onCreate() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        if (this.status == null) {
            this.status = ShowInventoryStatus.ACTIVE;
        }
        if (this.showStartTime != null) {
            this.showStartTime = this.showStartTime.truncatedTo(ChronoUnit.MILLIS);
        }
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }
}
