package com.screenly.payment.client;

import com.screenly.payment.exception.PaymentProviderTransientException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Deterministic simulated payment provider for development and automated testing.
 * Contains no production gateway credentials and enforces provider-side idempotency by request key.
 */
@Component
public class SimulatedPaymentGatewayProvider implements PaymentGatewayProvider {

    public static final String PROVIDER_NAME = "SIMULATED_GATEWAY";

    private final boolean allowTestDirectives;
    private final Map<String, ProviderChargeResult> chargeCache = new ConcurrentHashMap<>();
    private final Map<String, ProviderStatusResult> verifyOverrides = new ConcurrentHashMap<>();
    private final Map<String, Queue<Object>> refundScripts = new ConcurrentHashMap<>();
    private final Map<String, ProviderRefundResult> completedRefunds = new ConcurrentHashMap<>();
    private final Map<String, ProviderRefundStatusResult> refundVerifyOverrides = new ConcurrentHashMap<>();

    public SimulatedPaymentGatewayProvider(
            @Value("${screenly.payment.simulated.allow-test-directives:true}") boolean allowTestDirectives
    ) {
        this.allowTestDirectives = allowTestDirectives;
    }

    @Override
    public String providerName() {
        return PROVIDER_NAME;
    }

    @Override
    public ProviderChargeResult initiatePayment(ProviderChargeRequest request) {
        ProviderChargeResult cached = chargeCache.get(request.providerRequestKey());
        if (cached != null) {
            return cached;
        }

        String scenario = resolveScenario(request.simulationScenario());
        String deterministicPaymentId = deterministicToken("sim-pay", request.providerRequestKey(), 20);
        String deterministicTxRef = deterministicToken("TXN", request.providerRequestKey(), 16).toUpperCase(Locale.ROOT);

        if ("TIMEOUT".equals(scenario)) {
            throw new PaymentProviderTransientException("Simulated payment gateway timeout");
        }

        ProviderChargeResult result;
        if ("DECLINE".equals(scenario)) {
            result = new ProviderChargeResult(
                    ChargeOutcome.FAILED,
                    deterministicPaymentId,
                    null,
                    request.amount(),
                    request.currency(),
                    "Payment declined by simulated issuer"
            );
        } else if ("ASYNC_PENDING".equals(scenario)) {
            result = new ProviderChargeResult(
                    ChargeOutcome.PROCESSING,
                    deterministicPaymentId,
                    null,
                    request.amount(),
                    request.currency(),
                    null
            );
        } else {
            result = new ProviderChargeResult(
                    ChargeOutcome.SUCCEEDED,
                    deterministicPaymentId,
                    deterministicTxRef,
                    request.amount(),
                    request.currency(),
                    null
            );
        }

        ProviderChargeResult existing = chargeCache.putIfAbsent(request.providerRequestKey(), result);
        return existing != null ? existing : result;
    }

    @Override
    public ProviderStatusResult verifyPayment(ProviderVerifyRequest request) {
        ProviderStatusResult override = verifyOverrides.get(request.providerRequestKey());
        if (override != null) {
            return override;
        }

        ProviderChargeResult cached = chargeCache.get(request.providerRequestKey());
        if (cached == null) {
            return new ProviderStatusResult(
                    VerifyOutcome.NOT_FOUND,
                    request.providerPaymentId(),
                    null,
                    null,
                    null,
                    "Payment was not registered with simulated provider"
            );
        }

        return switch (cached.outcome()) {
            case SUCCEEDED -> new ProviderStatusResult(
                    VerifyOutcome.SUCCEEDED,
                    cached.providerPaymentId(),
                    cached.transactionReference(),
                    cached.authorizedAmount(),
                    cached.authorizedCurrency(),
                    null
            );
            case PROCESSING -> new ProviderStatusResult(
                    VerifyOutcome.PROCESSING,
                    cached.providerPaymentId(),
                    null,
                    cached.authorizedAmount(),
                    cached.authorizedCurrency(),
                    null
            );
            case FAILED -> new ProviderStatusResult(
                    VerifyOutcome.FAILED,
                    cached.providerPaymentId(),
                    null,
                    cached.authorizedAmount(),
                    cached.authorizedCurrency(),
                    cached.failureReason()
            );
        };
    }

    @Override
    public ProviderRefundResult refundPayment(ProviderRefundRequest request) {
        ProviderRefundResult completed = completedRefunds.get(request.idempotencyKey());
        if (completed != null) {
            return completed;
        }

        Queue<Object> script = refundScripts.get(request.idempotencyKey());
        if (script != null) {
            Object next = script.poll();
            if (next instanceof RuntimeException ex) {
                throw ex;
            }
            if (next instanceof ProviderRefundResult scriptedResult) {
                if (scriptedResult.outcome() == RefundOutcome.SUCCEEDED) {
                    completedRefunds.putIfAbsent(request.idempotencyKey(), scriptedResult);
                }
                return scriptedResult;
            }
        }

        String providerRefundId = deterministicToken("sim-ref", request.idempotencyKey(), 20);
        String refundRef = deterministicToken("REF", request.idempotencyKey(), 16).toUpperCase(Locale.ROOT);
        ProviderRefundResult result = new ProviderRefundResult(
                RefundOutcome.SUCCEEDED,
                providerRefundId,
                refundRef,
                request.amount(),
                request.currency(),
                null
        );
        completedRefunds.putIfAbsent(request.idempotencyKey(), result);
        return result;
    }

    @Override
    public ProviderRefundStatusResult verifyRefund(ProviderRefundVerifyRequest request) {
        ProviderRefundStatusResult override = refundVerifyOverrides.get(request.idempotencyKey());
        if (override != null) {
            return override;
        }

        ProviderRefundResult completed = completedRefunds.get(request.idempotencyKey());
        if (completed != null && completed.outcome() == RefundOutcome.SUCCEEDED) {
            return new ProviderRefundStatusResult(
                    VerifyRefundOutcome.SUCCEEDED,
                    completed.providerRefundId(),
                    completed.refundReference(),
                    completed.refundedAmount(),
                    completed.refundedCurrency(),
                    null
            );
        }

        return new ProviderRefundStatusResult(
                VerifyRefundOutcome.NOT_FOUND,
                request.providerRefundId(),
                null,
                null,
                null,
                "Refund was not registered with simulated provider"
        );
    }

    public void overrideVerifyOutcome(String providerRequestKey, ProviderStatusResult statusResult) {
        verifyOverrides.put(providerRequestKey, statusResult);
    }

    public void overrideRefundVerifyOutcome(String idempotencyKey, ProviderRefundStatusResult statusResult) {
        refundVerifyOverrides.put(idempotencyKey, statusResult);
    }

    public void registerCompletedRefundDirectly(
            String idempotencyKey,
            String providerRefundId,
            String refundReference,
            java.math.BigDecimal amount,
            String currency
    ) {
        completedRefunds.put(idempotencyKey, new ProviderRefundResult(
                RefundOutcome.SUCCEEDED,
                providerRefundId,
                refundReference,
                amount,
                currency,
                null
        ));
    }

    public void enqueueRefundScriptStep(String idempotencyKey, Object step) {
        refundScripts.computeIfAbsent(idempotencyKey, key -> new ConcurrentLinkedQueue<>()).add(step);
    }

    public void clearState() {
        chargeCache.clear();
        verifyOverrides.clear();
        refundScripts.clear();
        completedRefunds.clear();
        refundVerifyOverrides.clear();
    }

    private String resolveScenario(String rawScenario) {
        if (!allowTestDirectives || rawScenario == null || rawScenario.isBlank()) {
            return "SUCCESS";
        }
        return rawScenario.trim().toUpperCase(Locale.ROOT);
    }

    private static String deterministicToken(String prefix, String seed, int hexLength) {
        UUID uuid = UUID.nameUUIDFromBytes((prefix + ":" + seed).getBytes(StandardCharsets.UTF_8));
        String compact = uuid.toString().replace("-", "");
        return prefix + "-" + compact.substring(0, Math.min(hexLength, compact.length()));
    }
}
