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
 * Authoritative payment entity enforcing one logical payment per booking and idempotent user retries.
 */
@Entity
@Table(name = "payments")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Payment {

    @Id
    private UUID id;

    @Column(name = "booking_id", nullable = false, unique = true)
    private UUID bookingId;

    @Column(name = "booking_reference", nullable = false, length = 32)
    private String bookingReference;

    @Column(name = "user_id", nullable = false)
    private UUID userId;

    @Column(name = "user_email", nullable = false, length = 160)
    private String userEmail;

    @Column(name = "show_id", nullable = false)
    private UUID showId;

    @Column(name = "idempotency_key", nullable = false, length = 128)
    private String idempotencyKey;

    @Column(name = "request_hash", nullable = false, length = 64)
    private String requestHash;

    @Column(nullable = false, precision = 10, scale = 2)
    private BigDecimal amount;

    @Column(nullable = false, length = 10)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(name = "payment_method", nullable = false, length = 40)
    private PaymentMethod paymentMethod;

    @Column(name = "provider_name", nullable = false, length = 40)
    private String providerName;

    @Column(name = "provider_request_key", nullable = false, unique = true, length = 128)
    private String providerRequestKey;

    @Column(name = "provider_payment_id", unique = true, length = 128)
    private String providerPaymentId;

    @Column(name = "transaction_reference", unique = true, length = 64)
    private String transactionReference;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private PaymentStatus status;

    @Column(name = "failure_reason", length = 255)
    private String failureReason;

    @Column(name = "reconcile_attempts", nullable = false)
    private int reconcileAttempts;

    @Column(name = "max_reconcile_attempts", nullable = false)
    private int maxReconcileAttempts;

    @Column(name = "next_reconcile_at")
    private Instant nextReconcileAt;

    @Column(name = "locked_until")
    private Instant lockedUntil;

    @Column(name = "last_error", length = 500)
    private String lastError;

    @Column(name = "paid_at")
    private Instant paidAt;

    @Column(name = "failed_at")
    private Instant failedAt;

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
        if (this.providerRequestKey == null) {
            this.providerRequestKey = "pay-" + this.id;
        }
        if (this.status == null) {
            this.status = PaymentStatus.INITIATED;
        }
        if (this.maxReconcileAttempts <= 0) {
            this.maxReconcileAttempts = 8;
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
        if (this.nextReconcileAt != null) {
            this.nextReconcileAt = this.nextReconcileAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.lockedUntil != null) {
            this.lockedUntil = this.lockedUntil.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.paidAt != null) {
            this.paidAt = this.paidAt.truncatedTo(ChronoUnit.MILLIS);
        }
        if (this.failedAt != null) {
            this.failedAt = this.failedAt.truncatedTo(ChronoUnit.MILLIS);
        }
    }
}
