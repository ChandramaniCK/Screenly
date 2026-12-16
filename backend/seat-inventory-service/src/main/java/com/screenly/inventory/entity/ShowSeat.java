package com.screenly.inventory.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/**
 * Authoritative PostgreSQL seat availability record scoped uniquely to (show_id, seat_number).
 */
@Entity
@Table(name = "show_seats")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class ShowSeat {

    @Id
    private UUID id;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "show_id", nullable = false)
    private ShowInventory show;

    @Column(name = "seat_number", nullable = false, length = 16)
    private String seatNumber;

    @Column(name = "row_label", nullable = false, length = 8)
    private String rowLabel;

    @Column(name = "column_number", nullable = false)
    private int columnNumber;

    @Column(name = "seat_tier", nullable = false, length = 30)
    private String seatTier;

    @Column(nullable = false, precision = 10, scale = 2)
    private BigDecimal price;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private SeatStatus status;

    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "active_reservation_id")
    private SeatReservation activeReservation;

    @Column(name = "locked_by_booking_id")
    private UUID lockedByBookingId;

    @Column(name = "lock_expires_at")
    private Instant lockExpiresAt;

    @Column(name = "booked_at")
    private Instant bookedAt;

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
        if (this.id == null) {
            this.id = UUID.randomUUID();
        }
        if (this.status == null) {
            this.status = SeatStatus.AVAILABLE;
        }
        if (this.lockExpiresAt != null) {
            this.lockExpiresAt = this.lockExpiresAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.bookedAt != null) {
            this.bookedAt = this.bookedAt.truncatedTo(ChronoUnit.MILLIS);
        }
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        if (this.lockExpiresAt != null) {
            this.lockExpiresAt = this.lockExpiresAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.bookedAt != null) {
            this.bookedAt = this.bookedAt.truncatedTo(ChronoUnit.MILLIS);
        }
        this.updatedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }
}
