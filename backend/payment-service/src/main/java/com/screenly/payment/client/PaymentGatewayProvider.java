package com.screenly.payment.client;

import com.screenly.payment.entity.PaymentMethod;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Abstraction over an external payment gateway supporting idempotent initiation,
 * status verification for uncertain outcomes, idempotent refunds, and callback verification.
 */
public interface PaymentGatewayProvider {

    String providerName();

    ProviderChargeResult initiatePayment(ProviderChargeRequest request);

    ProviderStatusResult verifyPayment(ProviderVerifyRequest request);

    ProviderRefundResult refundPayment(ProviderRefundRequest request);

    ProviderRefundStatusResult verifyRefund(ProviderRefundVerifyRequest request);

    record ProviderChargeRequest(
            UUID paymentId,
            UUID bookingId,
            String bookingReference,
            String providerRequestKey,
            BigDecimal amount,
            String currency,
            PaymentMethod paymentMethod,
            String userEmail,
            String correlationId,
            String simulationScenario
    ) {
    }

    enum ChargeOutcome {
        SUCCEEDED,
        PROCESSING,
        FAILED
    }

    record ProviderChargeResult(
            ChargeOutcome outcome,
            String providerPaymentId,
            String transactionReference,
            BigDecimal authorizedAmount,
            String authorizedCurrency,
            String failureReason
    ) {
    }

    record ProviderVerifyRequest(
            UUID paymentId,
            UUID bookingId,
            String providerRequestKey,
            String providerPaymentId,
            BigDecimal expectedAmount,
            String expectedCurrency,
            String correlationId
    ) {
    }

    enum VerifyOutcome {
        SUCCEEDED,
        PROCESSING,
        FAILED,
        NOT_FOUND
    }

    record ProviderStatusResult(
            VerifyOutcome outcome,
            String providerPaymentId,
            String transactionReference,
            BigDecimal settledAmount,
            String settledCurrency,
            String failureReason
    ) {
    }

    record ProviderRefundRequest(
            UUID refundId,
            UUID paymentId,
            UUID bookingId,
            String idempotencyKey,
            String providerPaymentId,
            String transactionReference,
            BigDecimal amount,
            String currency,
            String reason,
            String correlationId
    ) {
    }

    enum RefundOutcome {
        SUCCEEDED,
        PROCESSING,
        FAILED
    }

    record ProviderRefundResult(
            RefundOutcome outcome,
            String providerRefundId,
            String refundReference,
            BigDecimal refundedAmount,
            String refundedCurrency,
            String failureReason
    ) {
    }

    record ProviderRefundVerifyRequest(
            UUID refundId,
            UUID paymentId,
            UUID bookingId,
            String idempotencyKey,
            String providerRefundId,
            BigDecimal expectedAmount,
            String expectedCurrency,
            String correlationId
    ) {
    }

    enum VerifyRefundOutcome {
        SUCCEEDED,
        PROCESSING,
        FAILED,
        NOT_FOUND
    }

    record ProviderRefundStatusResult(
            VerifyRefundOutcome outcome,
            String providerRefundId,
            String refundReference,
            BigDecimal refundedAmount,
            String refundedCurrency,
            String failureReason
    ) {
    }
}
