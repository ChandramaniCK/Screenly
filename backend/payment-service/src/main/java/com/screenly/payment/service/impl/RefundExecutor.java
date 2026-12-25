package com.screenly.payment.service.impl;

import com.screenly.payment.client.PaymentGatewayProvider;
import com.screenly.payment.entity.RefundStatus;
import com.screenly.payment.exception.PaymentProviderProtocolException;
import com.screenly.payment.exception.PaymentProviderTransientException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.util.Optional;
import java.util.UUID;

/**
 * Executes leased provider refund calls outside database transactions with duplicate-refund protection,
 * response validation, exponential backoff retries, and explicit terminal failure recording.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class RefundExecutor {

    private final PaymentTransactionService transactionService;
    private final PaymentGatewayProvider paymentGatewayProvider;
    private final ObjectProvider<MeterRegistry> meterRegistryProvider;

    @Value("${screenly.payment.refund.lease-duration-ms:120000}")
    private long leaseDurationMs = 120000L;

    @Value("${screenly.payment.refund.initial-backoff-ms:5000}")
    private long initialBackoffMs = 5000L;

    @Value("${screenly.payment.refund.max-backoff-ms:120000}")
    private long maxBackoffMs = 120000L;

    public void executeImmediateRefund(UUID refundId, String correlationId) {
        if (refundId == null) {
            return;
        }
        Optional<PaymentTransactionService.ClaimedRefundTask> claimed =
                transactionService.claimSingleRefundForImmediateExecution(refundId, leaseDurationMs);
        claimed.ifPresent(task -> executeClaimedRefund(task, correlationId));
    }

    public void executeClaimedRefund(PaymentTransactionService.ClaimedRefundTask task, String correlationId) {
        // Verify with the provider first on retries or final expired-lease recovery so we never double-refund
        // or prematurely fail a refund that succeeded externally before a crash.
        if (task.verifyBeforeRefund() || task.finalVerifyOnly()) {
            boolean proceedToIssueRefund = verifyExistingRefundWithProvider(task, correlationId);
            if (!proceedToIssueRefund) {
                return;
            }
        }

        PaymentGatewayProvider.ProviderRefundResult result;
        try {
            result = paymentGatewayProvider.refundPayment(new PaymentGatewayProvider.ProviderRefundRequest(
                    task.refundId(),
                    task.paymentId(),
                    task.bookingId(),
                    task.idempotencyKey(),
                    task.providerPaymentId(),
                    task.transactionReference(),
                    task.amount(),
                    task.currency(),
                    task.reason(),
                    correlationId
            ));
            validateProviderRefundResult(task, result);
        } catch (PaymentProviderTransientException ex) {
            recordFailure(task, false, ex.getMessage());
            return;
        } catch (PaymentProviderProtocolException ex) {
            log.error("Provider refund protocol error for refund {} (booking {}): {}",
                    task.refundId(), task.bookingId(), ex.getMessage());
            recordFailure(task, true, ex.getMessage());
            return;
        } catch (RuntimeException ex) {
            recordFailure(task, false, ex.getMessage());
            return;
        }

        if (result.outcome() == PaymentGatewayProvider.RefundOutcome.SUCCEEDED) {
            transactionService.completeRefundSuccess(
                    task,
                    result.providerRefundId(),
                    result.refundReference(),
                    correlationId
            );
            return;
        }

        if (result.outcome() == PaymentGatewayProvider.RefundOutcome.PROCESSING) {
            recordFailure(task, false, "Provider refund is still processing");
            return;
        }

        recordFailure(
                task,
                true,
                result.failureReason() != null ? result.failureReason() : "Provider rejected refund"
        );
    }

    /**
     * Returns {@code true} only when verification confirmed NOT_FOUND and a fresh refund call is safe.
     */
    private boolean verifyExistingRefundWithProvider(
            PaymentTransactionService.ClaimedRefundTask task,
            String correlationId
    ) {
        PaymentGatewayProvider.ProviderRefundStatusResult verifyResult;
        try {
            verifyResult = paymentGatewayProvider.verifyRefund(new PaymentGatewayProvider.ProviderRefundVerifyRequest(
                    task.refundId(),
                    task.paymentId(),
                    task.bookingId(),
                    task.idempotencyKey(),
                    task.providerRefundId(),
                    task.amount(),
                    task.currency(),
                    correlationId
            ));
            validateProviderRefundVerifyResult(task, verifyResult);
        } catch (PaymentProviderProtocolException ex) {
            log.error("Provider refund verify protocol error for refund {} (booking {}): {}",
                    task.refundId(), task.bookingId(), ex.getMessage());
            recordFailure(task, true, ex.getMessage());
            return false;
        } catch (PaymentProviderTransientException ex) {
            recordFailure(
                    task,
                    task.finalVerifyOnly(),
                    "Refund verification transient failure: " + ex.getMessage()
            );
            return false;
        } catch (RuntimeException ex) {
            recordFailure(
                    task,
                    task.finalVerifyOnly(),
                    "Refund verification error: " + ex.getMessage()
            );
            return false;
        }

        return switch (verifyResult.outcome()) {
            case SUCCEEDED -> {
                transactionService.completeRefundSuccess(
                        task,
                        verifyResult.providerRefundId(),
                        verifyResult.refundReference(),
                        correlationId
                );
                yield false;
            }
            case PROCESSING -> {
                recordFailure(
                        task,
                        task.finalVerifyOnly(),
                        "Provider refund is still processing"
                );
                yield false;
            }
            case FAILED -> {
                recordFailure(
                        task,
                        true,
                        verifyResult.failureReason() != null ? verifyResult.failureReason() : "Provider rejected refund"
                );
                yield false;
            }
            case NOT_FOUND -> {
                if (task.finalVerifyOnly()) {
                    recordFailure(
                            task,
                            true,
                            "Refund was not found at provider during final lease-expiry verification"
                    );
                    yield false;
                }
                yield true;
            }
        };
    }

    private static void validateProviderRefundVerifyResult(
            PaymentTransactionService.ClaimedRefundTask task,
            PaymentGatewayProvider.ProviderRefundStatusResult result
    ) {
        if (result == null || result.outcome() == null) {
            throw new PaymentProviderProtocolException("Provider returned null refund verification outcome");
        }
        if (result.outcome() == PaymentGatewayProvider.VerifyRefundOutcome.SUCCEEDED) {
            if (result.refundReference() == null || result.refundReference().isBlank()) {
                throw new PaymentProviderProtocolException("Provider SUCCEEDED refund verification is missing refundReference");
            }
            if (result.refundedAmount() != null && result.refundedAmount().compareTo(task.amount()) != 0) {
                throw new PaymentProviderProtocolException("Provider verified refund amount does not match payment amount");
            }
            if (result.refundedCurrency() != null && !result.refundedCurrency().isBlank()
                    && !result.refundedCurrency().trim().equalsIgnoreCase(task.currency())) {
                throw new PaymentProviderProtocolException("Provider verified refund currency does not match payment currency");
            }
        }
    }

    public void recordLeaseExpiryFailures(int count) {
        if (count > 0) {
            incrementCounter("screenly.payment.refund.failed", "reason", "lease_expired", count);
        }
    }

    private void recordFailure(
            PaymentTransactionService.ClaimedRefundTask task,
            boolean permanentFailure,
            String errorMessage
    ) {
        PaymentTransactionService.RefundAttemptOutcome outcome = transactionService.recordRefundRetryOrPermanentFailure(
                task,
                permanentFailure,
                initialBackoffMs,
                maxBackoffMs,
                errorMessage
        );
        if (!outcome.updated()) {
            return;
        }
        if (outcome.nextStatus() == RefundStatus.FAILED) {
            log.error("Refund {} for booking {} reached terminal FAILED (attempts={}): {}",
                    task.refundId(), task.bookingId(), outcome.retryCount(), errorMessage);
            incrementCounter("screenly.payment.refund.failed", "reason",
                    permanentFailure ? "provider_rejected" : "retries_exhausted", 1);
        } else {
            log.warn("Refund {} for booking {} retry {}/{} scheduled after error: {}",
                    task.refundId(), task.bookingId(), outcome.retryCount(), task.maxRetries(), errorMessage);
            incrementCounter("screenly.payment.refund.retry", "reason", "transient_error", 1);
        }
    }

    private static void validateProviderRefundResult(
            PaymentTransactionService.ClaimedRefundTask task,
            PaymentGatewayProvider.ProviderRefundResult result
    ) {
        if (result == null || result.outcome() == null) {
            throw new PaymentProviderProtocolException("Provider returned null refund outcome");
        }
        if (result.outcome() == PaymentGatewayProvider.RefundOutcome.SUCCEEDED) {
            if (result.refundReference() == null || result.refundReference().isBlank()) {
                throw new PaymentProviderProtocolException("Provider SUCCEEDED refund is missing refundReference");
            }
            if (result.refundedAmount() != null && result.refundedAmount().compareTo(task.amount()) != 0) {
                throw new PaymentProviderProtocolException("Provider refunded amount does not match payment amount");
            }
            if (result.refundedCurrency() != null && !result.refundedCurrency().isBlank()
                    && !result.refundedCurrency().trim().equalsIgnoreCase(task.currency())) {
                throw new PaymentProviderProtocolException("Provider refunded currency does not match payment currency");
            }
        }
    }

    private void incrementCounter(String name, String tagKey, String tagValue, double amount) {
        MeterRegistry registry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        if (registry != null) {
            Counter.builder(name)
                    .tag(tagKey, tagValue != null ? tagValue : "unknown")
                    .register(registry)
                    .increment(amount);
        }
    }
}
