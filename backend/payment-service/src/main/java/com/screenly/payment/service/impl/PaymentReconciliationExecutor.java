package com.screenly.payment.service.impl;

import com.screenly.payment.client.PaymentGatewayProvider;
import com.screenly.payment.exception.PaymentProviderProtocolException;
import com.screenly.payment.exception.PaymentProviderTransientException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.UUID;

/**
 * Verifies stale INITIATED / PROCESSING payments against the external provider outside database transactions,
 * healing crashes between provider calls and local persistence or outbox writes.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentReconciliationExecutor {

    private final PaymentTransactionService transactionService;
    private final PaymentGatewayProvider paymentGatewayProvider;
    private final RefundExecutor refundExecutor;

    @Value("${screenly.payment.reconcile.initial-backoff-ms:5000}")
    private long initialBackoffMs = 5000L;

    @Value("${screenly.payment.reconcile.max-backoff-ms:120000}")
    private long maxBackoffMs = 120000L;

    public void executeClaimedReconciliation(
            PaymentTransactionService.ClaimedPaymentReconcile claimed,
            String correlationId
    ) {
        PaymentGatewayProvider.ProviderStatusResult statusResult;
        try {
            statusResult = paymentGatewayProvider.verifyPayment(new PaymentGatewayProvider.ProviderVerifyRequest(
                    claimed.paymentId(),
                    claimed.bookingId(),
                    claimed.providerRequestKey(),
                    claimed.providerPaymentId(),
                    claimed.amount(),
                    claimed.currency(),
                    correlationId
            ));
            validateVerifyResult(claimed, statusResult);
        } catch (PaymentProviderTransientException ex) {
            log.warn("Transient error verifying payment {} (booking {}): {}",
                    claimed.paymentId(), claimed.bookingId(), ex.getMessage());
            transactionService.recordPaymentReconcileTransientError(
                    claimed,
                    ex.getMessage(),
                    initialBackoffMs,
                    maxBackoffMs,
                    correlationId
            );
            return;
        } catch (PaymentProviderProtocolException ex) {
            log.error("Provider protocol violation verifying payment {} (booking {}): {}",
                    claimed.paymentId(), claimed.bookingId(), ex.getMessage());
            transactionService.recordPaymentReconcileTransientError(
                    claimed,
                    ex.getMessage(),
                    initialBackoffMs,
                    maxBackoffMs,
                    correlationId
            );
            return;
        } catch (RuntimeException ex) {
            log.warn("Unexpected error verifying payment {} (booking {}): {}",
                    claimed.paymentId(), claimed.bookingId(), ex.getMessage());
            transactionService.recordPaymentReconcileTransientError(
                    claimed,
                    ex.getMessage(),
                    initialBackoffMs,
                    maxBackoffMs,
                    correlationId
            );
            return;
        }

        Optional<UUID> refundToExecute = transactionService.applyPaymentReconciliationOutcome(
                claimed,
                statusResult,
                initialBackoffMs,
                maxBackoffMs,
                correlationId
        );
        refundToExecute.ifPresent(refundId -> refundExecutor.executeImmediateRefund(refundId, correlationId));
    }

    private static void validateVerifyResult(
            PaymentTransactionService.ClaimedPaymentReconcile claimed,
            PaymentGatewayProvider.ProviderStatusResult result
    ) {
        if (result == null || result.outcome() == null) {
            throw new PaymentProviderProtocolException("Provider returned null verification outcome");
        }
        if (result.outcome() == PaymentGatewayProvider.VerifyOutcome.SUCCEEDED) {
            if (result.transactionReference() == null || result.transactionReference().isBlank()) {
                throw new PaymentProviderProtocolException("Provider SUCCEEDED verify result is missing transactionReference");
            }
            if (result.settledAmount() != null && result.settledAmount().compareTo(claimed.amount()) != 0) {
                throw new PaymentProviderProtocolException("Provider settled amount does not match expected payment amount");
            }
            if (result.settledCurrency() != null && !result.settledCurrency().isBlank()
                    && !result.settledCurrency().trim().equalsIgnoreCase(claimed.currency())) {
                throw new PaymentProviderProtocolException("Provider settled currency does not match expected payment currency");
            }
        }
    }
}
