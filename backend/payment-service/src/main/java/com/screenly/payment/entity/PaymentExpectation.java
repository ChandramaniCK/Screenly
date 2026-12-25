package com.screenly.payment.entity;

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

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/**
 * Local Saga projection of booking payment expectations built primarily from BookingCreatedEvent
 * and updated by terminal BookingCancelledEvent, BookingExpiredEvent, and SeatsExpiredEvent events.
 */
@Entity
@Table(name = "payment_expectations")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PaymentExpectation {

    @Id
    @Column(name = "booking_id", nullable = false)
    private UUID bookingId;

    @Column(name = "booking_reference", length = 32)
    private String bookingReference;

    @Column(name = "user_id")
    private UUID userId;

    @Column(name = "user_email", length = 160)
    private String userEmail;

    @Column(name = "show_id")
    private UUID showId;

    @Column(name = "seat_numbers", columnDefinition = "TEXT")
    private String seatNumbers;

    @Column(name = "expected_amount", precision = 10, scale = 2)
    private BigDecimal expectedAmount;

    @Column(length = 10)
    private String currency;

    @Column(name = "expires_at")
    private Instant expiresAt;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private PaymentExpectationStatus status;

    @Column(name = "terminal_event_type", length = 128)
    private String terminalEventType;

    @Column(name = "terminal_reason", length = 255)
    private String terminalReason;

    @Column(name = "terminal_at")
    private Instant terminalAt;

    @Version
    @Column(nullable = false)
    private long version;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    public List<String> getSeatNumberList() {
        if (seatNumbers == null || seatNumbers.isBlank()) {
            return List.of();
        }
        return Arrays.stream(seatNumbers.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    public void setSeatNumberList(List<String> seats) {
        if (seats == null || seats.isEmpty()) {
            this.seatNumbers = null;
            return;
        }
        this.seatNumbers = String.join(",", seats);
    }

    @PrePersist
    void onCreate() {
        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        truncateTimestamps();
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        truncateTimestamps();
        this.updatedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    private void truncateTimestamps() {
        if (this.expiresAt != null) {
            this.expiresAt = this.expiresAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.terminalAt != null) {
            this.terminalAt = this.terminalAt.truncatedTo(ChronoUnit.MILLIS);
        }
    }
}
