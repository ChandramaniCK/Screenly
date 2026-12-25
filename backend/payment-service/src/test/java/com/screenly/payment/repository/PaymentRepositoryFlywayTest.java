package com.screenly.payment.repository;

import com.screenly.payment.entity.OutboxEvent;
import com.screenly.payment.entity.OutboxStatus;
import com.screenly.payment.entity.Payment;
import com.screenly.payment.entity.PaymentCallback;
import com.screenly.payment.entity.PaymentExpectation;
import com.screenly.payment.entity.PaymentExpectationStatus;
import com.screenly.payment.entity.PaymentMethod;
import com.screenly.payment.entity.PaymentStatus;
import com.screenly.payment.entity.ProcessedEvent;
import com.screenly.payment.entity.Refund;
import com.screenly.payment.entity.RefundStatus;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
@ActiveProfiles("test")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class PaymentRepositoryFlywayTest {

    @Autowired
    private PaymentExpectationRepository expectationRepository;

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private RefundRepository refundRepository;

    @Autowired
    private PaymentCallbackRepository callbackRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private EntityManager entityManager;

    @Test
    void shouldPersistSchemaEntitiesEnforceConstraintsAndOptimisticLocking() {
        UUID userId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        PaymentExpectation expectation = expectationRepository.saveAndFlush(PaymentExpectation.builder()
                .bookingId(bookingId)
                .bookingReference("SCR-20261224-H201")
                .userId(userId)
                .userEmail("flyway@screenly.dev")
                .showId(showId)
                .seatNumbers("A1,A2")
                .expectedAmount(new BigDecimal("499.50"))
                .currency("INR")
                .expiresAt(Instant.now().plusSeconds(300))
                .status(PaymentExpectationStatus.OPEN)
                .build());

        assertThat(expectation.getExpectedAmount()).isEqualByComparingTo("499.50");
        assertThat(expectation.getSeatNumberList()).containsExactly("A1", "A2");

        Payment payment = paymentRepository.saveAndFlush(Payment.builder()
                .bookingId(bookingId)
                .bookingReference("SCR-20261224-H201")
                .userId(userId)
                .userEmail("flyway@screenly.dev")
                .showId(showId)
                .idempotencyKey("h2-key-1")
                .requestHash("hash-1")
                .amount(new BigDecimal("499.50"))
                .currency("INR")
                .paymentMethod(PaymentMethod.CARD)
                .providerName("SIMULATED_GATEWAY")
                .providerPaymentId("sim-pay-h2-1")
                .transactionReference("TXN-H2-1")
                .status(PaymentStatus.SUCCEEDED)
                .paidAt(Instant.now())
                .build());

        assertThat(payment.getAmount().scale()).isEqualTo(2);

        // Duplicate (userId, idempotencyKey) on another booking violates uk_payments_user_idempotency
        UUID otherBookingId = UUID.randomUUID();
        expectationRepository.saveAndFlush(PaymentExpectation.builder()
                .bookingId(otherBookingId)
                .bookingReference("SCR-20261224-H202")
                .userId(userId)
                .userEmail("flyway@screenly.dev")
                .showId(showId)
                .seatNumbers("B1")
                .expectedAmount(new BigDecimal("250.00"))
                .currency("INR")
                .expiresAt(Instant.now().plusSeconds(300))
                .status(PaymentExpectationStatus.OPEN)
                .build());
        assertThatThrownBy(() -> paymentRepository.saveAndFlush(Payment.builder()
                .bookingId(otherBookingId)
                .bookingReference("SCR-20261224-H202")
                .userId(userId)
                .userEmail("flyway@screenly.dev")
                .showId(showId)
                .idempotencyKey("h2-key-1")
                .requestHash("hash-2")
                .amount(new BigDecimal("250.00"))
                .currency("INR")
                .paymentMethod(PaymentMethod.UPI)
                .providerName("SIMULATED_GATEWAY")
                .status(PaymentStatus.INITIATED)
                .build()))
                .isInstanceOf(DataIntegrityViolationException.class);
        entityManager.clear();

        // Optimistic locking on Payment
        Payment first = paymentRepository.findById(payment.getId()).orElseThrow();
        entityManager.detach(first);
        Payment second = paymentRepository.findById(payment.getId()).orElseThrow();
        second.setLastError("updated-by-worker-2");
        paymentRepository.saveAndFlush(second);
        entityManager.detach(second);

        first.setLastError("stale-worker-1");
        assertThatThrownBy(() -> paymentRepository.saveAndFlush(first))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
        entityManager.clear();

        // Refund, callback, outbox & processed_events persist and enforce unique invariants
        Refund refund = refundRepository.saveAndFlush(Refund.builder()
                .paymentId(payment.getId())
                .bookingId(bookingId)
                .userId(userId)
                .idempotencyKey("refund-" + payment.getId())
                .amount(new BigDecimal("499.50"))
                .currency("INR")
                .status(RefundStatus.SUCCEEDED)
                .reason("Cancelled")
                .providerName("SIMULATED_GATEWAY")
                .providerRefundId("sim-ref-1")
                .refundReference("REF-H2-1")
                .refundedAt(Instant.now())
                .build());
        assertThat(refund.getId()).isNotNull();

        callbackRepository.saveAndFlush(PaymentCallback.builder()
                .providerName("SIMULATED_GATEWAY")
                .callbackId("cb-h2-1")
                .paymentId(payment.getId())
                .outcome(PaymentStatus.SUCCEEDED)
                .providerPaymentId("sim-pay-h2-1")
                .transactionReference("TXN-H2-1")
                .build());
        assertThat(callbackRepository.findByProviderNameAndCallbackId("SIMULATED_GATEWAY", "cb-h2-1")).isPresent();

        OutboxEvent outbox = outboxEventRepository.saveAndFlush(OutboxEvent.builder()
                .aggregateType("Payment")
                .aggregateId(bookingId.toString())
                .eventType("PaymentSuccessEvent")
                .topic("screenly.payment.success")
                .payload("{\"bookingId\":\"" + bookingId + "\"}")
                .status(OutboxStatus.PENDING)
                .build());
        assertThat(outbox.getCreatedAt()).isNotNull();

        UUID eventId = UUID.randomUUID();
        processedEventRepository.saveAndFlush(ProcessedEvent.builder()
                .eventId(eventId)
                .eventType("BookingCreatedEvent")
                .bookingId(bookingId)
                .build());
        assertThat(processedEventRepository.existsByEventId(eventId)).isTrue();
    }
}
