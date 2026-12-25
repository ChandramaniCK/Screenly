package com.screenly.payment.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

/**
 * Deduplication record for verified provider callbacks keyed by (provider_name, callback_id).
 */
@Entity
@Table(name = "payment_callbacks")
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PaymentCallback {

    @Id
    private UUID id;

    @Column(name = "provider_name", nullable = false, length = 40)
    private String providerName;

    @Column(name = "callback_id", nullable = false, length = 128)
    private String callbackId;

    @Column(name = "payment_id", nullable = false)
    private UUID paymentId;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 20)
    private PaymentStatus outcome;

    @Column(name = "provider_payment_id", length = 128)
    private String providerPaymentId;

    @Column(name = "transaction_reference", length = 64)
    private String transactionReference;

    @Column(name = "received_at", nullable = false, updatable = false)
    private Instant receivedAt;

    @PrePersist
    void onCreate() {
        if (this.id == null) {
            this.id = UUID.randomUUID();
        }
        if (this.receivedAt == null) {
            this.receivedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        } else {
            this.receivedAt = this.receivedAt.truncatedTo(ChronoUnit.MILLIS);
        }
    }
}
