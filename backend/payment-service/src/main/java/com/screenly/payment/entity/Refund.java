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
import java.util.UUID;

/**
 * Durable, retryable, idempotent refund record enforcing at most one refund per payment/booking.
 */
@Entity
@Table(name = "refunds")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Refund {

    @Id
    private UUID id;

    @Column(name = "payment_id", nullable = false, unique = true)
    private UUID paymentId;

    @Column(name = "booking_id", nullable = false, unique = true)
    private UUID bookingId;

    @Column(name = "user_id", nullable = false)
    private UUID userId;

    @Column(name = "idempotency_key", nullable = false, unique = true, length = 128)
    private String idempotencyKey;

    @Column(nullable = false, precision = 10, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, length = 10)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private RefundStatus status;

    @Column(nullable = false, length = 255)
    private String reason;

    @Column(name = "trigger_event_id")
    private UUID triggerEventId;

    @Column(name = "trigger_event_type", length = 128)
    private String triggerEventType;

    @Column(name = "provider_name", nullable = false, length = 40)
    private String providerName;

    @Column(name = "provider_refund_id", unique = true, length = 128)
    private String providerRefundId;

    @Column(name = "refund_reference", unique = true, length = 64)
    private String refundReference;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "max_retries", nullable = false)
    private int maxRetries;

    @Column(name = "next_attempt_at", nullable = false)
    private Instant nextAttemptAt;

    @Column(name = "locked_until")
    private Instant lockedUntil;

    @Column(name = "last_attempt_at")
    private Instant lastAttemptAt;

    @Column(name = "last_error", length = 500)
    private String lastError;

    @Column(name = "refunded_at")
    private Instant refundedAt;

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
            this.status = RefundStatus.PENDING;
        }
        if (this.maxRetries <= 0) {
            this.maxRetries = 6;
        }
        if (this.nextAttemptAt == null) {
            this.nextAttemptAt = now;
        }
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
        if (this.nextAttemptAt != null) {
            this.nextAttemptAt = this.nextAttemptAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.lockedUntil != null) {
            this.lockedUntil = this.lockedUntil.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.lastAttemptAt != null) {
            this.lastAttemptAt = this.lastAttemptAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.refundedAt != null) {
            this.refundedAt = this.refundedAt.truncatedTo(ChronoUnit.MILLIS);
        }
    }
}
