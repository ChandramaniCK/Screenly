package com.screenly.payment.repository;

import com.screenly.payment.entity.PaymentCallback;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

public interface PaymentCallbackRepository extends JpaRepository<PaymentCallback, UUID> {

    Optional<PaymentCallback> findByProviderNameAndCallbackId(String providerName, String callbackId);

    @Modifying
    @Query(value = """
            INSERT INTO payment_callbacks (
                id, provider_name, callback_id, payment_id, outcome,
                provider_payment_id, transaction_reference, received_at
            ) VALUES (
                :id, :providerName, :callbackId, :paymentId, :outcome,
                :providerPaymentId, :transactionReference, :receivedAt
            )
            ON CONFLICT (provider_name, callback_id) DO NOTHING
            """, nativeQuery = true)
    int insertIfAbsent(
            @Param("id") UUID id,
            @Param("providerName") String providerName,
            @Param("callbackId") String callbackId,
            @Param("paymentId") UUID paymentId,
            @Param("outcome") String outcome,
            @Param("providerPaymentId") String providerPaymentId,
            @Param("transactionReference") String transactionReference,
            @Param("receivedAt") Instant receivedAt
    );
}
