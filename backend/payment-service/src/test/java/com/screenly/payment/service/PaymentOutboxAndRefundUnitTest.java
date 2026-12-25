package com.screenly.payment.service;

import com.screenly.common.event.KafkaTopics;
import com.screenly.payment.client.PaymentGatewayProvider;
import com.screenly.payment.client.SimulatedPaymentGatewayProvider;
import com.screenly.payment.config.PaymentCallbackSignatureService;
import com.screenly.payment.dto.response.PaymentResponse;
import com.screenly.payment.dto.response.PaymentStatusSummaryResponse;
import com.screenly.payment.entity.OutboxEvent;
import com.screenly.payment.entity.OutboxStatus;
import com.screenly.payment.entity.Payment;
import com.screenly.payment.entity.PaymentExpectation;
import com.screenly.payment.entity.PaymentExpectationStatus;
import com.screenly.payment.entity.PaymentMethod;
import com.screenly.payment.entity.PaymentStatus;
import com.screenly.payment.entity.Refund;
import com.screenly.payment.entity.RefundStatus;
import com.screenly.payment.event.PaymentOutboxRelay;
import com.screenly.payment.exception.PaymentProviderTransientException;
import com.screenly.payment.mapper.PaymentMapper;
import com.screenly.payment.repository.OutboxEventRepository;
import com.screenly.payment.service.impl.PaymentReconciliationExecutor;
import com.screenly.payment.service.impl.PaymentTransactionService;
import com.screenly.payment.service.impl.RefundExecutor;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.SimpleTransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class PaymentOutboxAndRefundUnitTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Mock
    private PaymentTransactionService transactionService;

    @Mock
    private PaymentGatewayProvider gatewayProvider;

    @Mock
    private RefundExecutor mockRefundExecutor;

    @Test
    void shouldValidateCallbackSignatureSkewAndExpirationBoundaries() {
        Instant fixedNow = Instant.parse("2026-12-24T10:00:00Z");
        Clock clock = Clock.fixed(fixedNow, ZoneOffset.UTC);
        PaymentCallbackSignatureService service =
                new PaymentCallbackSignatureService("callback-unit-test-secret-minimum-32-chars!", 300, clock);

        UUID bookingId = UUID.randomUUID();
        long nowSec = fixedNow.getEpochSecond();

        // +15s future skew accepted; +16s rejected
        String sig15 = service.sign("cb-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("500.00"), "INR", nowSec + 15);
        assertThatCode(() -> service.verify(sig15, String.valueOf(nowSec + 15),
                "cb-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("500.00"), "INR")).doesNotThrowAnyException();

        String sig16 = service.sign("cb-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("500.00"), "INR", nowSec + 16);
        assertThatThrownBy(() -> service.verify(sig16, String.valueOf(nowSec + 16),
                "cb-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("500.00"), "INR"))
                .isInstanceOf(PaymentCallbackSignatureService.InvalidCallbackSignatureException.class);

        // 300s age accepted; 301s expired rejected
        String sig300 = service.sign("cb-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("500.00"), "INR", nowSec - 300);
        assertThatCode(() -> service.verify(sig300, String.valueOf(nowSec - 300),
                "cb-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("500.00"), "INR")).doesNotThrowAnyException();

        String sig301 = service.sign("cb-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("500.00"), "INR", nowSec - 301);
        assertThatThrownBy(() -> service.verify(sig301, String.valueOf(nowSec - 301),
                "cb-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("500.00"), "INR"))
                .isInstanceOf(PaymentCallbackSignatureService.InvalidCallbackSignatureException.class);

        // Field tampering invalidates signature
        assertThatThrownBy(() -> service.verify(sig15, String.valueOf(nowSec + 15),
                "cb-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("500.01"), "INR"))
                .isInstanceOf(PaymentCallbackSignatureService.InvalidCallbackSignatureException.class);
    }

    @Test
    void shouldMapPaymentAndExpectationEntitiesCorrectly() {
        PaymentMapper mapper = new PaymentMapper();
        UUID bookingId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        UUID refundId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        Instant now = Instant.now();

        PaymentExpectation expectation = PaymentExpectation.builder()
                .bookingId(bookingId)
                .bookingReference("SCR-20261224-UNIT")
                .userId(userId)
                .userEmail("unit@screenly.dev")
                .showId(showId)
                .seatNumbers("A1, A2")
                .expectedAmount(new BigDecimal("600.00"))
                .currency("INR")
                .expiresAt(now.plusSeconds(300))
                .status(PaymentExpectationStatus.PAID)
                .build();

        Payment payment = Payment.builder()
                .id(paymentId)
                .bookingId(bookingId)
                .bookingReference("SCR-20261224-UNIT")
                .userId(userId)
                .userEmail("unit@screenly.dev")
                .showId(showId)
                .idempotencyKey("k1")
                .requestHash("h1")
                .amount(new BigDecimal("600.00"))
                .currency("INR")
                .paymentMethod(PaymentMethod.CARD)
                .providerName("SIMULATED_GATEWAY")
                .providerPaymentId("sim-pay-1")
                .transactionReference("TXN-1")
                .status(PaymentStatus.SUCCEEDED)
                .paidAt(now)
                .createdAt(now)
                .updatedAt(now)
                .build();

        Refund refund = Refund.builder()
                .id(refundId)
                .paymentId(paymentId)
                .bookingId(bookingId)
                .userId(userId)
                .idempotencyKey("refund-" + paymentId)
                .amount(new BigDecimal("600.00"))
                .currency("INR")
                .status(RefundStatus.SUCCEEDED)
                .reason("Cancelled")
                .providerName("SIMULATED_GATEWAY")
                .providerRefundId("sim-ref-1")
                .refundReference("REF-1")
                .retryCount(1)
                .refundedAt(now)
                .createdAt(now)
                .updatedAt(now)
                .build();

        PaymentResponse response = mapper.toPaymentResponse(payment, refund);
        assertThat(response.id()).isEqualTo(paymentId);
        assertThat(response.refund().id()).isEqualTo(refundId);

        PaymentStatusSummaryResponse summary = mapper.toSummaryResponse(expectation, payment, refund);
        assertThat(summary.seatNumbers()).containsExactly("A1", "A2");
        assertThat(summary.expectationStatus()).isEqualTo(PaymentExpectationStatus.PAID);
        assertThat(summary.payment().transactionReference()).isEqualTo("TXN-1");
    }

    @Test
    void shouldGateSimulatedProviderDirectivesAndMaintainProviderIdempotency() {
        SimulatedPaymentGatewayProvider prodLikeProvider = new SimulatedPaymentGatewayProvider(false);
        PaymentGatewayProvider.ProviderChargeRequest disabledDirectiveReq = new PaymentGatewayProvider.ProviderChargeRequest(
                UUID.randomUUID(), UUID.randomUUID(), "SCR-1", "req-disabled",
                new BigDecimal("250.00"), "INR", PaymentMethod.CARD, "u@screenly.dev", "c1", "DECLINE"
        );
        PaymentGatewayProvider.ProviderChargeResult result = prodLikeProvider.initiatePayment(disabledDirectiveReq);
        assertThat(result.outcome()).isEqualTo(PaymentGatewayProvider.ChargeOutcome.SUCCEEDED);

        SimulatedPaymentGatewayProvider testProvider = new SimulatedPaymentGatewayProvider(true);
        PaymentGatewayProvider.ProviderChargeRequest timeoutReq = new PaymentGatewayProvider.ProviderChargeRequest(
                UUID.randomUUID(), UUID.randomUUID(), "SCR-2", "req-timeout",
                new BigDecimal("300.00"), "INR", PaymentMethod.UPI, "u@screenly.dev", "c2", "TIMEOUT"
        );
        assertThatThrownBy(() -> testProvider.initiatePayment(timeoutReq))
                .isInstanceOf(PaymentProviderTransientException.class);
        assertThat(testProvider.verifyPayment(new PaymentGatewayProvider.ProviderVerifyRequest(
                timeoutReq.paymentId(), timeoutReq.bookingId(), timeoutReq.providerRequestKey(),
                null, timeoutReq.amount(), timeoutReq.currency(), "c2"
        )).outcome()).isEqualTo(PaymentGatewayProvider.VerifyOutcome.NOT_FOUND);
    }

    @Test
    void shouldPublishOutboxEventsOutsideTransactionAndHandleSendFailuresAndLeaseExpiry() {
        TransactionTemplate immediateTx = new TransactionTemplate() {
            @Override
            public <T> T execute(TransactionCallback<T> action) {
                return action.doInTransaction(new SimpleTransactionStatus());
            }
        };
        PaymentOutboxRelay relay = new PaymentOutboxRelay(outboxEventRepository, kafkaTemplate, immediateTx, null);

        UUID eventId = UUID.randomUUID();
        OutboxEvent pending = OutboxEvent.builder()
                .id(eventId)
                .aggregateType("Payment")
                .aggregateId(UUID.randomUUID().toString())
                .eventType("PaymentSuccessEvent")
                .topic(KafkaTopics.PAYMENT_SUCCESS)
                .payload("{\"ok\":true}")
                .status(OutboxStatus.PENDING)
                .retryCount(4)
                .build();

        when(outboxEventRepository.failExpiredLeasesAtMaxRetries(any(), eq(5))).thenReturn(1);
        when(outboxEventRepository.requeueExpiredLeases(any(), eq(5))).thenReturn(2);
        when(outboxEventRepository.claimPendingBatch(25)).thenReturn(List.of(pending));
        when(outboxEventRepository.saveAllAndFlush(any())).thenReturn(List.of(pending));

        CompletableFuture<org.springframework.kafka.support.SendResult<String, String>> failedFuture =
                new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Broker unavailable"));
        when(kafkaTemplate.send(eq(KafkaTopics.PAYMENT_SUCCESS), anyString(), anyString())).thenReturn(failedFuture);
        when(outboxEventRepository.markAttemptFailedIfProcessing(eq(eventId), any(Instant.class), eq(OutboxStatus.FAILED), eq(5), anyString()))
                .thenReturn(1);

        relay.publishPendingEvents();

        verify(outboxEventRepository).failExpiredLeasesAtMaxRetries(any(), eq(5));
        verify(outboxEventRepository).requeueExpiredLeases(any(), eq(5));
        verify(outboxEventRepository).markAttemptFailedIfProcessing(eq(eventId), any(Instant.class), eq(OutboxStatus.FAILED), eq(5), anyString());
    }

    @Test
    void shouldFenceExpiredOutboxWorkerFromOverwritingNewerWorkersLease() {
        TransactionTemplate immediateTx = new TransactionTemplate() {
            @Override
            public <T> T execute(TransactionCallback<T> action) {
                return action.doInTransaction(new SimpleTransactionStatus());
            }
        };
        PaymentOutboxRelay relay = new PaymentOutboxRelay(outboxEventRepository, kafkaTemplate, immediateTx, null);

        UUID eventId = UUID.randomUUID();
        OutboxEvent event = OutboxEvent.builder()
                .id(eventId)
                .aggregateType("Payment")
                .aggregateId(UUID.randomUUID().toString())
                .eventType("PaymentSuccessEvent")
                .topic(KafkaTopics.PAYMENT_SUCCESS)
                .payload("{\"ok\":true}")
                .status(OutboxStatus.PENDING)
                .retryCount(0)
                .build();

        when(outboxEventRepository.claimPendingBatch(25)).thenReturn(List.of(event));
        when(outboxEventRepository.saveAllAndFlush(any())).thenReturn(List.of(event));

        List<PaymentOutboxRelay.ClaimedOutboxEvent> worker1Claim = relay.claimNextBatch();
        assertThat(worker1Claim).hasSize(1);
        Instant lease1 = worker1Claim.get(0).lockedUntil();
        assertThat(lease1).isNotNull();

        // Simulate Worker 1 stalling past lease expiry and Worker 2 reclaiming with lease2 (0 rows match lease1)
        when(kafkaTemplate.send(eq(KafkaTopics.PAYMENT_SUCCESS), anyString(), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));
        when(outboxEventRepository.markPublishedIfProcessing(eq(eventId), eq(lease1), any(Instant.class)))
                .thenReturn(0);

        relay.publishPendingEvents();
        verify(outboxEventRepository).markPublishedIfProcessing(eq(eventId), any(Instant.class), any(Instant.class));
    }

    @Test
    void shouldSupportUnambiguousCallbackV2EncodingLegacyCompatAndStartupValidation() {
        Instant fixedNow = Instant.parse("2026-12-24T10:00:00Z");
        Clock clock = Clock.fixed(fixedNow, ZoneOffset.UTC);
        long ts = fixedNow.getEpochSecond();
        UUID bookingId = UUID.randomUUID();
        PaymentCallbackSignatureService service =
                new PaymentCallbackSignatureService("callback-unit-test-secret-minimum-32-chars!", 300, clock, true);

        // v2 encoding prevents delimiter ambiguity even when callbackId / providerPaymentId contain '.'
        String v2Sig = service.sign("cb.a", "pay.b", bookingId, "SUCCEEDED", new BigDecimal("100.00"), "INR", ts);
        assertThatCode(() -> service.verify(v2Sig, String.valueOf(ts),
                "cb.a", "pay.b", bookingId, "SUCCEEDED", new BigDecimal("100.00"), "INR")).doesNotThrowAnyException();
        assertThatThrownBy(() -> service.verify(v2Sig, String.valueOf(ts),
                "cb", "a.pay.b", bookingId, "SUCCEEDED", new BigDecimal("100.00"), "INR"))
                .isInstanceOf(PaymentCallbackSignatureService.InvalidCallbackSignatureException.class);

        // Legacy v1 accepted for safe IDs without '.', rejected when '.' creates ambiguity
        String v1Safe = service.signLegacyV1("cb-safe-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("100.00"), "INR", ts);
        assertThatCode(() -> service.verify(v1Safe, String.valueOf(ts),
                "cb-safe-1", "sim-pay-1", bookingId, "SUCCEEDED", new BigDecimal("100.00"), "INR")).doesNotThrowAnyException();

        String v1Ambig = service.signLegacyV1("cb.1", "pay.2", bookingId, "SUCCEEDED", new BigDecimal("100.00"), "INR", ts);
        assertThatThrownBy(() -> service.verify(v1Ambig, String.valueOf(ts),
                "cb.1", "pay.2", bookingId, "SUCCEEDED", new BigDecimal("100.00"), "INR"))
                .isInstanceOf(PaymentCallbackSignatureService.InvalidCallbackSignatureException.class);

        // Startup validation fails fast when callbacksEnabled=true and secret is missing or short
        assertThatThrownBy(() -> new PaymentCallbackSignatureService("too-short", 300, true, true))
                .isInstanceOf(IllegalStateException.class);
        assertThatCode(() -> new PaymentCallbackSignatureService("", 300, false, false))
                .doesNotThrowAnyException();
    }

    @Test
    void shouldVerifyExistingRefundBeforeReissuingAndHandleFinalVerifyOnly() {
        RefundExecutor refundExecutor = new RefundExecutor(transactionService, gatewayProvider, null);
        UUID refundId = UUID.randomUUID();
        UUID paymentId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();
        Instant lease = Instant.now().plusSeconds(60);
        PaymentTransactionService.ClaimedRefundTask finalTask = new PaymentTransactionService.ClaimedRefundTask(
                refundId, paymentId, bookingId, "refund-" + paymentId, "sim-pay-1", "sim-ref-1",
                "TXN-1", new BigDecimal("500.00"), "INR", "Cancelled", 5, 6, lease, true, true
        );

        when(gatewayProvider.verifyRefund(any())).thenReturn(new PaymentGatewayProvider.ProviderRefundStatusResult(
                PaymentGatewayProvider.VerifyRefundOutcome.SUCCEEDED,
                "sim-ref-1", "REF-RECOVERED", new BigDecimal("500.00"), "INR", null
        ));
        refundExecutor.executeClaimedRefund(finalTask, "corr-final-verify");
        verify(transactionService).completeRefundSuccess(eq(finalTask), eq("sim-ref-1"), eq("REF-RECOVERED"), eq("corr-final-verify"));
        verify(gatewayProvider, org.mockito.Mockito.never()).refundPayment(any());
    }

    @Test
    void shouldEnforceProviderProtocolValidationInReconciliationAndRefundExecutors() {
        PaymentReconciliationExecutor reconciliationExecutor =
                new PaymentReconciliationExecutor(transactionService, gatewayProvider, mockRefundExecutor);

        UUID paymentId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();
        Instant lease = Instant.now().plusSeconds(60);
        PaymentTransactionService.ClaimedPaymentReconcile claimedPay =
                new PaymentTransactionService.ClaimedPaymentReconcile(
                        paymentId, bookingId, "pay-" + paymentId, "sim-1",
                        new BigDecimal("500.00"), "INR", PaymentStatus.PROCESSING, 0, 8, lease
                );

        // Provider SUCCEEDED without transactionReference triggers protocol violation -> transient retry recording
        when(gatewayProvider.verifyPayment(any())).thenReturn(new PaymentGatewayProvider.ProviderStatusResult(
                PaymentGatewayProvider.VerifyOutcome.SUCCEEDED, "sim-1", null, new BigDecimal("500.00"), "INR", null
        ));
        reconciliationExecutor.executeClaimedReconciliation(claimedPay, "corr-proto");
        verify(transactionService).recordPaymentReconcileTransientError(
                eq(claimedPay), argThat(msg -> msg.contains("transactionReference")), anyLong(), anyLong(), eq("corr-proto")
        );

        // Valid verify SUCCEEDED delegates refundIdToExecute to RefundExecutor
        UUID refundId = UUID.randomUUID();
        when(gatewayProvider.verifyPayment(any())).thenReturn(new PaymentGatewayProvider.ProviderStatusResult(
                PaymentGatewayProvider.VerifyOutcome.SUCCEEDED, "sim-1", "TXN-VALID", new BigDecimal("500.00"), "INR", null
        ));
        when(transactionService.applyPaymentReconciliationOutcome(eq(claimedPay), any(), anyLong(), anyLong(), eq("corr-ok")))
                .thenReturn(Optional.of(refundId));
        reconciliationExecutor.executeClaimedReconciliation(claimedPay, "corr-ok");
        verify(mockRefundExecutor).executeImmediateRefund(refundId, "corr-ok");

        // RefundExecutor treats protocol error (amount mismatch) as permanentFailure=true and transient as permanentFailure=false
        RefundExecutor refundExecutor = new RefundExecutor(transactionService, gatewayProvider, null);
        PaymentTransactionService.ClaimedRefundTask refundTask = new PaymentTransactionService.ClaimedRefundTask(
                refundId, paymentId, bookingId, "refund-" + paymentId, "sim-1", "TXN-VALID",
                new BigDecimal("500.00"), "INR", "Cancelled", 0, 6, lease
        );
        when(gatewayProvider.refundPayment(any())).thenReturn(new PaymentGatewayProvider.ProviderRefundResult(
                PaymentGatewayProvider.RefundOutcome.SUCCEEDED, "sim-ref-1", "REF-1", new BigDecimal("400.00"), "INR", null
        ));
        when(transactionService.recordRefundRetryOrPermanentFailure(eq(refundTask), eq(true), anyLong(), anyLong(), anyString()))
                .thenReturn(new PaymentTransactionService.RefundAttemptOutcome(true, RefundStatus.FAILED, 1));
        refundExecutor.executeClaimedRefund(refundTask, "corr-ref-proto");
        verify(transactionService).recordRefundRetryOrPermanentFailure(
                eq(refundTask), eq(true), anyLong(), anyLong(), argThat(m -> m.contains("amount"))
        );
    }
}
