package com.screenly.inventory.entity;

import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.ManyToOne;
import jakarta.persistence.OneToMany;
import jakarta.persistence.OrderBy;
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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Persistent reservation tracking record keyed by Booking Service's bookingId and Idempotency-Key.
 */
@Entity
@Table(name = "seat_reservations")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class SeatReservation {

    @Id
    private UUID id;

    @Column(name = "booking_id", nullable = false, unique = true)
    private UUID bookingId;

    @ManyToOne(fetch = FetchType.LAZY, optional = false)
    @JoinColumn(name = "show_id", nullable = false)
    private ShowInventory show;

    @Column(name = "idempotency_key", length = 128)
    private String idempotencyKey;

    @Column(name = "request_hash", length = 64)
    private String requestHash;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private ReservationStatus status;

    @Column(name = "seat_count", nullable = false)
    private int seatCount;

    @Column(name = "expires_at", nullable = false)
    private Instant expiresAt;

    @Column(name = "confirmed_at")
    private Instant confirmedAt;

    @Column(name = "released_at")
    private Instant releasedAt;

    @Column(name = "expired_at")
    private Instant expiredAt;

    @Column(name = "release_reason", length = 255)
    private String releaseReason;

    @Version
    @Column(nullable = false)
    private long version;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @OneToMany(mappedBy = "reservation", cascade = CascadeType.ALL, orphanRemoval = true)
    @OrderBy("seatNumber ASC")
    @Builder.Default
    private List<SeatReservationItem> items = new ArrayList<>();

    public void addItem(ShowSeat showSeat) {
        SeatReservationItem item = SeatReservationItem.builder()
                .reservation(this)
                .showSeat(showSeat)
                .seatNumber(showSeat.getSeatNumber())
                .build();
        this.items.add(item);
    }

    @PrePersist
    void onCreate() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        if (this.id == null) {
            this.id = UUID.randomUUID();
        }
        if (this.status == null) {
            this.status = ReservationStatus.RESERVED;
        }
        if (this.idempotencyKey != null) {
            String trimmed = this.idempotencyKey.trim();
            this.idempotencyKey = trimmed.isEmpty() ? null : trimmed;
        }
        truncateLifecycleTimestamps();
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        truncateLifecycleTimestamps();
        this.updatedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    private void truncateLifecycleTimestamps() {
        if (this.expiresAt != null) {
            this.expiresAt = this.expiresAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.confirmedAt != null) {
            this.confirmedAt = this.confirmedAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.releasedAt != null) {
            this.releasedAt = this.releasedAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.expiredAt != null) {
            this.expiredAt = this.expiredAt.truncatedTo(ChronoUnit.MILLIS);
        }
    }
}
