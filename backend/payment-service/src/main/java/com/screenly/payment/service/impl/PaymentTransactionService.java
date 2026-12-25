package com.screenly.payment.service.impl;

import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.BookingCancelledEvent;
import com.screenly.common.event.payload.BookingCreatedEvent;
import com.screenly.common.event.payload.BookingExpiredEvent;
import com.screenly.common.event.payload.PaymentFailedEvent;
import com.screenly.common.event.payload.PaymentSuccessEvent;
import com.screenly.common.event.payload.SeatsExpiredEvent;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ForbiddenException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.payment.client.PaymentGatewayProvider;
import com.screenly.payment.dto.request.ProviderCallbackRequest;
import com.screenly.payment.dto.response.PaymentResponse;
import com.screenly.payment.entity.Payment;
import com.screenly.payment.entity.PaymentExpectation;
import com.screenly.payment.entity.PaymentExpectationStatus;
import com.screenly.payment.entity.PaymentMethod;
import com.screenly.payment.entity.PaymentStatus;
import com.screenly.payment.entity.Refund;
import com.screenly.payment.entity.RefundStatus;
import com.screenly.payment.event.KafkaTopicConfig;
import com.screenly.payment.event.PaymentOutboxWriter;
import com.screenly.payment.event.PaymentRefundedPayload;
import com.screenly.payment.mapper.PaymentMapper;
import com.screenly.payment.repository.PaymentCallbackRepository;
import com.screenly.payment.repository.PaymentExpectationRepository;
import com.screenly.payment.repository.PaymentRepository;
import com.screenly.payment.repository.ProcessedEventRepository;
import com.screenly.payment.repository.RefundRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.persistence.EntityManager;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Coordinates atomic PostgreSQL state transitions across payment expectations, payments, refunds,
 * inbox deduplication, and outbox event persistence. Always locks payment_expectations before
 * payments and refunds to prevent deadlocks, and never invokes external providers inside transactions.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentTransactionService {

    public record BeginPaymentResult(
            boolean replayed,
            PaymentResponse existingResponse,
            UUID paymentId,
            UUID bookingId,
            String bookingReference,
            String providerRequestKey,
            BigDecimal amount,
            String currency,
            PaymentMethod paymentMethod,
            String userEmail
    ) {
    }

    public record PaymentCompletionResult(
            PaymentResponse response,
            UUID refundIdToExecute
    ) {
    }

    public record ClaimedPaymentReconcile(
            UUID paymentId,
            UUID bookingId,
            String providerRequestKey,
            String providerPaymentId,
            BigDecimal amount,
            String currency,
            PaymentStatus currentStatus,
            int reconcileAttempts,
            int maxReconcileAttempts,
            Instant lockedUntil
    ) {
    }

    public record PaymentReconcileClaimBatch(
            List<ClaimedPaymentReconcile> payments,
            int expiredLeaseFailures,
            int expiredLeaseRequeued
    ) {
    }

    public record ClaimedRefundTask(
            UUID refundId,
            UUID paymentId,
            UUID bookingId,
            String idempotencyKey,
            String providerPaymentId,
            String providerRefundId,
            String transactionReference,
            BigDecimal amount,
            String currency,
            String reason,
            int retryCount,
            int maxRetries,
            Instant lockedUntil,
            boolean verifyBeforeRefund,
            boolean finalVerifyOnly
    ) {
        public ClaimedRefundTask(
                UUID refundId,
                UUID paymentId,
                UUID bookingId,
                String idempotencyKey,
                String providerPaymentId,
                String transactionReference,
                BigDecimal amount,
                String currency,
                String reason,
                int retryCount,
                int maxRetries,
                Instant lockedUntil
        ) {
            this(refundId, paymentId, bookingId, idempotencyKey, providerPaymentId, null,
                    transactionReference, amount, currency, reason, retryCount, maxRetries, lockedUntil,
                    retryCount > 0, false);
        }
    }

    public record RefundClaimBatch(
            List<ClaimedRefundTask> refunds,
            int expiredLeaseFailures,
            int expiredLeaseRequeued
    ) {
    }

    public record RefundAttemptOutcome(
            boolean updated,
            RefundStatus nextStatus,
            int retryCount
    ) {
    }

    private final PaymentExpectationRepository expectationRepository;
    private final PaymentRepository paymentRepository;
    private final RefundRepository refundRepository;
    private final PaymentCallbackRepository callbackRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final PaymentOutboxWriter outboxWriter;
    private final PaymentMapper paymentMapper;
    private final EntityManager entityManager;
    private final ObjectProvider<MeterRegistry> meterRegistryProvider;

    @Value("${screenly.payment.reconcile.stale-processing-ms:45000}")
    private long staleProcessingMs = 45000L;

    @Value("${screenly.payment.reconcile.max-attempts:8}")
    private int maxReconcileAttempts = 8;

    @Value("${screenly.payment.refund.max-retries:6}")
    private int maxRefundRetries = 6;

    @Transactional
    public void applyBookingCreatedEvent(
            UUID eventId,
            String eventType,
            BookingCreatedEvent payload
    ) {
        validateBookingCreatedPayload(payload);
        Instant now = currentMillis();
        String effectiveType = resolveEventType(eventType, "BookingCreatedEvent");

        int insertedInbox = processedEventRepository.insertIfAbsent(eventId, effectiveType, payload.bookingId(), now);
        if (insertedInbox == 0) {
            log.debug("Skipping duplicate BookingCreatedEvent {} for booking {}", eventId, payload.bookingId());
            return;
        }

        List<String> normalizedSeats = normalizeSeatNumbers(payload.seatNumbers());
        String joinedSeats = String.join(",", normalizedSeats);
        String normalizedEmail = InternalIdentityAssertionService.normalizeAndValidateEmail(payload.userEmail());
        String normalizedCurrency = normalizeCurrency(payload.currency());
        BigDecimal normalizedAmount = payload.totalAmount();
        Instant expiresAt = payload.expiresAt().truncatedTo(ChronoUnit.MILLIS);

        int inserted = expectationRepository.insertIfAbsent(
                payload.bookingId(),
                payload.bookingReference().trim(),
                payload.userId(),
                normalizedEmail,
                payload.showId(),
                joinedSeats,
                normalizedAmount,
                normalizedCurrency,
                expiresAt,
                PaymentExpectationStatus.OPEN.name(),
                null,
                null,
                null,
                now
        );
        if (inserted > 0) {
            return;
        }

        PaymentExpectation existing = expectationRepository.findForUpdateByBookingId(payload.bookingId()).orElse(null);
        if (existing == null) {
            return;
        }

        // Preserve terminal CANCELLED / EXPIRED / PAID / FAILED state if out-of-order terminal event arrived first;
        // safely backfill missing metadata without reopening payment eligibility.
        if (existing.getBookingReference() == null) {
            existing.setBookingReference(payload.bookingReference().trim());
        }
        if (existing.getUserId() == null) {
            existing.setUserId(payload.userId());
        }
        if (existing.getUserEmail() == null) {
            existing.setUserEmail(normalizedEmail);
        }
        if (existing.getShowId() == null) {
            existing.setShowId(payload.showId());
        }
        if (existing.getSeatNumbers() == null) {
            existing.setSeatNumbers(joinedSeats);
        }
        if (existing.getExpectedAmount() == null) {
            existing.setExpectedAmount(normalizedAmount);
        }
        if (existing.getCurrency() == null) {
            existing.setCurrency(normalizedCurrency);
        }
        if (existing.getExpiresAt() == null) {
            existing.setExpiresAt(expiresAt);
        }
        expectationRepository.saveAndFlush(existing);
    }

    @Transactional
    public Optional<UUID> applyBookingCancelledEvent(
            UUID eventId,
            String eventType,
            BookingCancelledEvent payload,
            String providerName
    ) {
        if (payload == null || payload.bookingId() == null) {
            throw new IllegalArgumentException("BookingCancelledEvent is missing bookingId");
        }
        Instant now = currentMillis();
        String effectiveType = resolveEventType(eventType, "BookingCancelledEvent");
        int insertedInbox = processedEventRepository.insertIfAbsent(eventId, effectiveType, payload.bookingId(), now);
        if (insertedInbox == 0) {
            return Optional.empty();
        }

        String reason = truncateReason(
                (payload.reason() != null && !payload.reason().isBlank()) ? payload.reason() : "Booking cancelled",
                "Booking cancelled"
        );
        Instant terminalAt = payload.cancelledAt() != null ? payload.cancelledAt().truncatedTo(ChronoUnit.MILLIS) : now;
        List<String> seats = payload.seatNumbers() != null && !payload.seatNumbers().isEmpty()
                ? normalizeSeatNumbersSafe(payload.seatNumbers())
                : null;
        String joinedSeats = (seats != null && !seats.isEmpty()) ? String.join(",", seats) : null;

        int insertedExpectation = expectationRepository.insertIfAbsent(
                payload.bookingId(),
                trimOrNull(payload.bookingReference(), 32),
                payload.userId(),
                trimOrNull(payload.userEmail(), 160),
                payload.showId(),
                joinedSeats,
                null,
                null,
                null,
                PaymentExpectationStatus.CANCELLED.name(),
                effectiveType,
                reason,
                terminalAt,
                now
        );
        if (insertedExpectation > 0) {
            return Optional.empty();
        }

        PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(payload.bookingId()).orElse(null);
        if (expectation == null) {
            return Optional.empty();
        }

        return applyTerminalExpectationAndTriggerRefundIfPaid(
                expectation,
                PaymentExpectationStatus.CANCELLED,
                eventId,
                effectiveType,
                reason,
                terminalAt,
                providerName,
                now
        );
    }

    @Transactional
    public Optional<UUID> applyBookingExpiredEvent(
            UUID eventId,
            String eventType,
            BookingExpiredEvent payload,
            String providerName
    ) {
        if (payload == null || payload.bookingId() == null) {
            throw new IllegalArgumentException("BookingExpiredEvent is missing bookingId");
        }
        Instant now = currentMillis();
        String effectiveType = resolveEventType(eventType, "BookingExpiredEvent");
        int insertedInbox = processedEventRepository.insertIfAbsent(eventId, effectiveType, payload.bookingId(), now);
        if (insertedInbox == 0) {
            return Optional.empty();
        }

        Instant terminalAt = payload.expiredAt() != null ? payload.expiredAt().truncatedTo(ChronoUnit.MILLIS) : now;
        int insertedExpectation = expectationRepository.insertIfAbsent(
                payload.bookingId(),
                trimOrNull(payload.bookingReference(), 32),
                payload.userId(),
                trimOrNull(payload.userEmail(), 160),
                payload.showId(),
                null,
                null,
                null,
                null,
                PaymentExpectationStatus.EXPIRED.name(),
                effectiveType,
                "Booking expired",
                terminalAt,
                now
        );
        if (insertedExpectation > 0) {
            return Optional.empty();
        }

        PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(payload.bookingId()).orElse(null);
        if (expectation == null) {
            return Optional.empty();
        }

        return applyTerminalExpectationAndTriggerRefundIfPaid(
                expectation,
                PaymentExpectationStatus.EXPIRED,
                eventId,
                effectiveType,
                "Booking expired",
                terminalAt,
                providerName,
                now
        );
    }

    @Transactional
    public Optional<UUID> applySeatsExpiredEvent(
            UUID eventId,
            String eventType,
            SeatsExpiredEvent payload,
            String providerName
    ) {
        if (payload == null || payload.bookingId() == null) {
            throw new IllegalArgumentException("SeatsExpiredEvent is missing bookingId");
        }
        Instant now = currentMillis();
        String effectiveType = resolveEventType(eventType, "SeatsExpiredEvent");
        int insertedInbox = processedEventRepository.insertIfAbsent(eventId, effectiveType, payload.bookingId(), now);
        if (insertedInbox == 0) {
            return Optional.empty();
        }

        Instant terminalAt = payload.expiredAt() != null ? payload.expiredAt().truncatedTo(ChronoUnit.MILLIS) : now;
        List<String> seats = payload.seatNumbers() != null && !payload.seatNumbers().isEmpty()
                ? normalizeSeatNumbersSafe(payload.seatNumbers())
                : null;
        String joinedSeats = (seats != null && !seats.isEmpty()) ? String.join(",", seats) : null;

        int insertedExpectation = expectationRepository.insertIfAbsent(
                payload.bookingId(),
                null,
                null,
                null,
                payload.showId(),
                joinedSeats,
                null,
                null,
                null,
                PaymentExpectationStatus.EXPIRED.name(),
                effectiveType,
                "Seat reservation expired",
                terminalAt,
                now
        );
        if (insertedExpectation > 0) {
            return Optional.empty();
        }

        PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(payload.bookingId()).orElse(null);
        if (expectation == null) {
            return Optional.empty();
        }

        return applyTerminalExpectationAndTriggerRefundIfPaid(
                expectation,
                PaymentExpectationStatus.EXPIRED,
                eventId,
                effectiveType,
                "Seat reservation expired",
                terminalAt,
                providerName,
                now
        );
    }

    @Transactional
    public BeginPaymentResult beginPaymentInitiation(
            UUID bookingId,
            UUID actorUserId,
            boolean isAdmin,
            String idempotencyKey,
            String requestHash,
            PaymentMethod paymentMethod,
            BigDecimal suppliedAmount,
            String suppliedCurrency,
            String providerName
    ) {
        Payment existingByIdempotency = paymentRepository
                .findByUserIdAndIdempotencyKey(actorUserId, idempotencyKey)
                .orElse(null);
        if (existingByIdempotency != null) {
            if (!existingByIdempotency.getBookingId().equals(bookingId)
                    || !existingByIdempotency.getRequestHash().equals(requestHash)) {
                throw new ConflictException(
                        "IDEMPOTENCY_KEY_REUSED",
                        "Idempotency-Key was already used with different payment parameters"
                );
            }
            Refund refund = refundRepository.findByPaymentId(existingByIdempotency.getId()).orElse(null);
            return new BeginPaymentResult(
                    true,
                    paymentMapper.toPaymentResponse(existingByIdempotency, refund),
                    existingByIdempotency.getId(),
                    existingByIdempotency.getBookingId(),
                    existingByIdempotency.getBookingReference(),
                    existingByIdempotency.getProviderRequestKey(),
                    existingByIdempotency.getAmount(),
                    existingByIdempotency.getCurrency(),
                    existingByIdempotency.getPaymentMethod(),
                    existingByIdempotency.getUserEmail()
            );
        }

        PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Payment expectation not found for booking: " + bookingId
                ));

        if (!isAdmin && (expectation.getUserId() == null || !expectation.getUserId().equals(actorUserId))) {
            throw new ForbiddenException("You do not have permission to pay for this booking");
        }

        // Re-check after acquiring expectation row lock in case a concurrent thread committed while we waited.
        Payment concurrentSameKey = paymentRepository
                .findByUserIdAndIdempotencyKey(actorUserId, idempotencyKey)
                .orElse(null);
        if (concurrentSameKey != null) {
            if (!concurrentSameKey.getBookingId().equals(bookingId)
                    || !concurrentSameKey.getRequestHash().equals(requestHash)) {
                throw new ConflictException(
                        "IDEMPOTENCY_KEY_REUSED",
                        "Idempotency-Key was already used with different payment parameters"
                );
            }
            Refund refund = refundRepository.findByPaymentId(concurrentSameKey.getId()).orElse(null);
            return new BeginPaymentResult(
                    true,
                    paymentMapper.toPaymentResponse(concurrentSameKey, refund),
                    concurrentSameKey.getId(),
                    concurrentSameKey.getBookingId(),
                    concurrentSameKey.getBookingReference(),
                    concurrentSameKey.getProviderRequestKey(),
                    concurrentSameKey.getAmount(),
                    concurrentSameKey.getCurrency(),
                    concurrentSameKey.getPaymentMethod(),
                    concurrentSameKey.getUserEmail()
            );
        }

        Payment existingForBooking = paymentRepository.findForUpdateByBookingId(bookingId).orElse(null);
        if (existingForBooking != null) {
            throw new ConflictException(
                    "PAYMENT_ALREADY_EXISTS",
                    "A payment already exists for booking " + bookingId + " in status " + existingForBooking.getStatus()
            );
        }

        Instant now = currentMillis();
        if (expectation.getStatus() == PaymentExpectationStatus.CANCELLED) {
            throw new ConflictException("BOOKING_CANCELLED", "Cannot initiate payment for a cancelled booking");
        }
        if (expectation.getStatus() == PaymentExpectationStatus.EXPIRED) {
            throw new ConflictException("BOOKING_EXPIRED", "Cannot initiate payment for an expired booking");
        }
        if (expectation.getStatus() == PaymentExpectationStatus.PAID) {
            throw new ConflictException("BOOKING_ALREADY_PAID", "Booking has already been paid");
        }
        if (expectation.getStatus() == PaymentExpectationStatus.FAILED) {
            throw new ConflictException("PAYMENT_ALREADY_FAILED", "Payment attempt for this booking has already failed");
        }
        if (expectation.getExpectedAmount() == null || expectation.getCurrency() == null || expectation.getExpiresAt() == null) {
            throw new ConflictException("BOOKING_NOT_READY_FOR_PAYMENT", "Booking payment expectation is incomplete");
        }
        if (!expectation.getExpiresAt().isAfter(now)) {
            expectation.setStatus(PaymentExpectationStatus.EXPIRED);
            expectation.setTerminalEventType("PaymentWindowElapsed");
            expectation.setTerminalReason("Booking payment window expired");
            expectation.setTerminalAt(now);
            expectationRepository.saveAndFlush(expectation);
            throw new ConflictException("BOOKING_EXPIRED", "Booking payment window has expired");
        }

        if (suppliedAmount != null && suppliedAmount.compareTo(expectation.getExpectedAmount()) != 0) {
            throw new BadRequestException(
                    "PAYMENT_AMOUNT_MISMATCH",
                    "Supplied payment amount does not match booking total"
            );
        }
        if (suppliedCurrency != null && !suppliedCurrency.isBlank()
                && !expectation.getCurrency().equalsIgnoreCase(suppliedCurrency.trim())) {
            throw new BadRequestException(
                    "PAYMENT_CURRENCY_MISMATCH",
                    "Supplied currency does not match booking currency"
            );
        }

        UUID paymentId = UUID.randomUUID();
        String providerRequestKey = "pay-" + paymentId;
        Payment payment = Payment.builder()
                .id(paymentId)
                .bookingId(expectation.getBookingId())
                .bookingReference(expectation.getBookingReference())
                .userId(expectation.getUserId())
                .userEmail(expectation.getUserEmail())
                .showId(expectation.getShowId())
                .idempotencyKey(idempotencyKey)
                .requestHash(requestHash)
                .amount(expectation.getExpectedAmount())
                .currency(expectation.getCurrency())
                .paymentMethod(paymentMethod)
                .providerName(providerName)
                .providerRequestKey(providerRequestKey)
                .status(PaymentStatus.INITIATED)
                .reconcileAttempts(0)
                .maxReconcileAttempts(Math.max(maxReconcileAttempts, 1))
                .nextReconcileAt(now.plusMillis(Math.max(staleProcessingMs, 1000L)))
                .build();

        Payment saved = paymentRepository.saveAndFlush(payment);
        incrementCounter("screenly.payment.initiated", "method", paymentMethod.name());

        return new BeginPaymentResult(
                false,
                null,
                saved.getId(),
                saved.getBookingId(),
                saved.getBookingReference(),
                saved.getProviderRequestKey(),
                saved.getAmount(),
                saved.getCurrency(),
                saved.getPaymentMethod(),
                saved.getUserEmail()
        );
    }

    @Transactional
    public PaymentCompletionResult applyProviderChargeResult(
            UUID paymentId,
            PaymentGatewayProvider.ProviderChargeResult result,
            String correlationId
    ) {
        Payment initialPayment = paymentRepository.findById(paymentId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment not found: " + paymentId));
        UUID bookingId = initialPayment.getBookingId();
        PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Payment expectation not found for booking: " + bookingId
                ));
        Payment payment = paymentRepository.findForUpdateById(paymentId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment not found: " + paymentId));

        Instant now = currentMillis();
        if (payment.getStatus() == PaymentStatus.SUCCEEDED) {
            Refund existingRefund = refundRepository.findByPaymentId(payment.getId()).orElse(null);
            return new PaymentCompletionResult(paymentMapper.toPaymentResponse(payment, existingRefund), null);
        }

        if (result.outcome() == PaymentGatewayProvider.ChargeOutcome.PROCESSING) {
            if (payment.getStatus() == PaymentStatus.FAILED) {
                return new PaymentCompletionResult(paymentMapper.toPaymentResponse(payment, null), null);
            }
            payment.setStatus(PaymentStatus.PROCESSING);
            if (result.providerPaymentId() != null && !result.providerPaymentId().isBlank()) {
                payment.setProviderPaymentId(result.providerPaymentId().trim());
            }
            payment.setNextReconcileAt(now.plusMillis(Math.max(staleProcessingMs, 1000L)));
            Payment saved = paymentRepository.saveAndFlush(payment);
            return new PaymentCompletionResult(paymentMapper.toPaymentResponse(saved, null), null);
        }

        if (result.outcome() == PaymentGatewayProvider.ChargeOutcome.SUCCEEDED) {
            if (payment.getStatus() == PaymentStatus.FAILED) {
                log.error("Late synchronous SUCCEEDED charge arrived for payment {} (booking {}) already marked FAILED; "
                                + "recording capture and scheduling automatic refund",
                        payment.getId(), payment.getBookingId());
            }
            return applyPaymentSucceededLocked(
                    expectation,
                    payment,
                    result.providerPaymentId(),
                    result.transactionReference(),
                    null,
                    payment.getStatus() == PaymentStatus.FAILED ? "LateSyncChargeSuccess" : "PaymentSuccessEvent",
                    correlationId,
                    now
            );
        }

        // Explicit provider decline
        if (payment.getStatus() == PaymentStatus.FAILED) {
            return new PaymentCompletionResult(paymentMapper.toPaymentResponse(payment, null), null);
        }
        return applyPaymentFailedLocked(
                expectation,
                payment,
                result.providerPaymentId(),
                result.failureReason(),
                correlationId,
                now
        );
    }

    @Transactional
    public PaymentResponse markPaymentUncertainForReconciliation(
            UUID paymentId,
            String errorMessage,
            long retryDelayMs
    ) {
        Payment payment = paymentRepository.findById(paymentId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment not found: " + paymentId));
        expectationRepository.findForUpdateByBookingId(payment.getBookingId());
        payment = paymentRepository.findForUpdateById(paymentId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment not found: " + paymentId));

        if (payment.getStatus() == PaymentStatus.SUCCEEDED || payment.getStatus() == PaymentStatus.FAILED) {
            Refund existingRefund = refundRepository.findByPaymentId(payment.getId()).orElse(null);
            return paymentMapper.toPaymentResponse(payment, existingRefund);
        }

        Instant now = currentMillis();
        payment.setStatus(PaymentStatus.PROCESSING);
        payment.setLastError(truncateError(errorMessage));
        payment.setNextReconcileAt(now.plusMillis(Math.max(retryDelayMs, 500L)));
        Payment saved = paymentRepository.saveAndFlush(payment);
        return paymentMapper.toPaymentResponse(saved, null);
    }

    @Transactional
    public PaymentCompletionResult processProviderCallback(
            ProviderCallbackRequest request,
            String providerName,
            String correlationId
    ) {
        PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(request.bookingId())
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Payment expectation not found for booking: " + request.bookingId()
                ));
        Payment payment = paymentRepository.findForUpdateByBookingId(request.bookingId())
                .orElseThrow(() -> new ResourceNotFoundException(
                        "Payment not found for booking: " + request.bookingId()
                ));

        if (!payment.getProviderName().equals(providerName)) {
            throw new ConflictException("PROVIDER_MISMATCH", "Callback provider does not match payment provider");
        }
        if (payment.getProviderPaymentId() != null
                && !payment.getProviderPaymentId().equals(request.providerPaymentId().trim())) {
            throw new BadRequestException("PROVIDER_PAYMENT_ID_MISMATCH", "Callback providerPaymentId does not match");
        }
        if (payment.getAmount().compareTo(request.amount()) != 0
                || !payment.getCurrency().equalsIgnoreCase(request.currency().trim())) {
            throw new BadRequestException("PAYMENT_AMOUNT_MISMATCH", "Callback amount or currency does not match payment");
        }

        String normalizedStatus = request.status().trim().toUpperCase(Locale.ROOT);
        PaymentStatus callbackOutcome;
        if ("SUCCEEDED".equals(normalizedStatus) || "SUCCESS".equals(normalizedStatus)) {
            if (request.transactionReference() == null || request.transactionReference().isBlank()) {
                throw new BadRequestException(
                        "MISSING_TRANSACTION_REFERENCE",
                        "Successful payment callback must include transactionReference"
                );
            }
            callbackOutcome = PaymentStatus.SUCCEEDED;
        } else if ("FAILED".equals(normalizedStatus)) {
            callbackOutcome = PaymentStatus.FAILED;
        } else {
            throw new BadRequestException("INVALID_CALLBACK_STATUS", "Unsupported callback status: " + request.status());
        }

        Instant now = currentMillis();
        int insertedCallback = callbackRepository.insertIfAbsent(
                UUID.randomUUID(),
                providerName,
                request.callbackId().trim(),
                payment.getId(),
                callbackOutcome.name(),
                request.providerPaymentId().trim(),
                trimOrNull(request.transactionReference(), 64),
                now
        );
        if (insertedCallback == 0) {
            Refund existingRefund = refundRepository.findByPaymentId(payment.getId()).orElse(null);
            return new PaymentCompletionResult(paymentMapper.toPaymentResponse(payment, existingRefund), null);
        }

        if (payment.getStatus() == PaymentStatus.SUCCEEDED) {
            // Never overwrite a successful payment with a failed callback.
            if (callbackOutcome == PaymentStatus.FAILED) {
                log.warn("Ignoring late FAILED callback {} for already SUCCEEDED payment {}",
                        request.callbackId(), payment.getId());
            }
            Optional<UUID> refundToTrigger = ensureRefundIfExpectationTerminal(
                    expectation,
                    payment,
                    null,
                    "PaymentCallback",
                    expectation.getTerminalReason() != null
                            ? expectation.getTerminalReason()
                            : "Booking was terminal before callback confirmation",
                    now
            );
            Refund refund = refundRepository.findByPaymentId(payment.getId()).orElse(null);
            return new PaymentCompletionResult(
                    paymentMapper.toPaymentResponse(payment, refund),
                    refundToTrigger.orElse(null)
            );
        }

        if (callbackOutcome == PaymentStatus.SUCCEEDED) {
            if (payment.getStatus() == PaymentStatus.FAILED) {
                log.error("Late SUCCEEDED callback {} arrived for payment {} (booking {}) already marked FAILED; "
                                + "recording capture and scheduling automatic refund",
                        request.callbackId(), payment.getId(), payment.getBookingId());
            }
            return applyPaymentSucceededLocked(
                    expectation,
                    payment,
                    request.providerPaymentId().trim(),
                    request.transactionReference().trim(),
                    null,
                    payment.getStatus() == PaymentStatus.FAILED ? "LateProviderCallbackSuccess" : "ProviderCallbackSuccess",
                    correlationId,
                    now
            );
        }

        if (payment.getStatus() == PaymentStatus.FAILED) {
            return new PaymentCompletionResult(paymentMapper.toPaymentResponse(payment, null), null);
        }
        return applyPaymentFailedLocked(
                expectation,
                payment,
                request.providerPaymentId().trim(),
                request.failureReason(),
                correlationId,
                now
        );
    }

    @Transactional
    public Optional<UUID> triggerInternalRefund(UUID bookingId, String rawReason) {
        return triggerInternalRefund(bookingId, rawReason, false);
    }

    @Transactional
    public Optional<UUID> triggerInternalRefund(UUID bookingId, String rawReason, boolean retryIfFailed) {
        PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment expectation not found for booking: " + bookingId));
        Payment payment = paymentRepository.findForUpdateByBookingId(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment not found for booking: " + bookingId));

        if (payment.getStatus() != PaymentStatus.SUCCEEDED) {
            throw new ConflictException(
                    "PAYMENT_NOT_REFUNDABLE",
                    "Only SUCCEEDED payments can be refunded (current status: " + payment.getStatus() + ")"
            );
        }

        String reason = truncateReason(
                (rawReason != null && !rawReason.isBlank()) ? rawReason : "Refund requested",
                "Refund requested"
        );
        Instant now = currentMillis();
        if (expectation.getStatus() == PaymentExpectationStatus.OPEN
                || expectation.getStatus() == PaymentExpectationStatus.PAID
                || expectation.getStatus() == PaymentExpectationStatus.FAILED) {
            expectation.setStatus(PaymentExpectationStatus.CANCELLED);
            expectation.setTerminalEventType("InternalRefundRequested");
            expectation.setTerminalReason(reason);
            expectation.setTerminalAt(now);
            expectationRepository.saveAndFlush(expectation);
        }

        Refund existing = refundRepository.findForUpdateByBookingId(bookingId).orElse(null);
        if (existing != null && existing.getStatus() == RefundStatus.FAILED) {
            if (!retryIfFailed) {
                throw new ConflictException(
                        "REFUND_FAILED_REQUIRES_RETRY",
                        "Previous refund attempt failed ("
                                + (existing.getLastError() != null ? existing.getLastError() : "unknown error")
                                + "); resubmit with retryIfFailed=true to verify with provider and retry safely"
                );
            }
            // Keep the exact same idempotencyKey and retryCount >= 1 so RefundExecutor verifies with provider first.
            existing.setStatus(RefundStatus.PENDING);
            existing.setRetryCount(Math.max(existing.getRetryCount(), 1));
            existing.setMaxRetries(Math.max(existing.getMaxRetries(), existing.getRetryCount() + 1));
            existing.setNextAttemptAt(now);
            existing.setLockedUntil(null);
            existing.setLastError("Manual retry requested; verifying with provider first");
            refundRepository.saveAndFlush(existing);
            return Optional.of(existing.getId());
        }

        return ensureRefundIfExpectationTerminal(
                expectation,
                payment,
                null,
                "InternalRefundRequested",
                reason,
                now
        );
    }

    @Transactional
    public PaymentReconcileClaimBatch claimDuePaymentReconciliationBatch(
            int batchSize,
            long leaseDurationMs,
            long initialBackoffMs,
            long maxBackoffMs
    ) {
        Instant now = currentMillis();
        int expiredFailed = 0;
        List<Payment> maxAttemptExpired = paymentRepository.claimExpiredReconcileLeasesAtMaxAttempts(now, Math.max(batchSize, 1));
        for (Payment expired : maxAttemptExpired) {
            PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(expired.getBookingId()).orElse(null);
            Payment lockedPayment = paymentRepository.findForUpdateById(expired.getId()).orElse(null);
            if (lockedPayment != null && (lockedPayment.getStatus() == PaymentStatus.INITIATED
                    || lockedPayment.getStatus() == PaymentStatus.PROCESSING)) {
                applyPaymentFailedLocked(
                        expectation,
                        lockedPayment,
                        lockedPayment.getProviderPaymentId(),
                        "Payment reconciliation lease expired after max attempts",
                        lockedPayment.getBookingId().toString(),
                        now
                );
                expiredFailed++;
            }
        }

        int requeued = paymentRepository.requeueExpiredReconcileLeases(now);
        List<Payment> claimed = paymentRepository.claimDueReconciliationBatch(now, Math.max(batchSize, 1));
        if (claimed.isEmpty()) {
            return new PaymentReconcileClaimBatch(List.of(), expiredFailed, requeued);
        }

        Instant leaseUntil = now.plusMillis(Math.max(leaseDurationMs, 1000L));
        List<ClaimedPaymentReconcile> results = new ArrayList<>(claimed.size());
        for (Payment payment : claimed) {
            payment.setLockedUntil(leaseUntil);
            results.add(new ClaimedPaymentReconcile(
                    payment.getId(),
                    payment.getBookingId(),
                    payment.getProviderRequestKey(),
                    payment.getProviderPaymentId(),
                    payment.getAmount(),
                    payment.getCurrency(),
                    payment.getStatus(),
                    payment.getReconcileAttempts(),
                    payment.getMaxReconcileAttempts(),
                    leaseUntil
            ));
        }
        paymentRepository.saveAllAndFlush(claimed);
        return new PaymentReconcileClaimBatch(results, expiredFailed, requeued);
    }

    @Transactional
    public Optional<UUID> applyPaymentReconciliationOutcome(
            ClaimedPaymentReconcile claimed,
            PaymentGatewayProvider.ProviderStatusResult statusResult,
            long initialBackoffMs,
            long maxBackoffMs,
            String correlationId
    ) {
        PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(claimed.bookingId()).orElse(null);
        Payment payment = paymentRepository.findForUpdateById(claimed.paymentId()).orElse(null);
        if (payment == null) {
            return Optional.empty();
        }
        if (payment.getStatus() == PaymentStatus.SUCCEEDED || payment.getStatus() == PaymentStatus.FAILED) {
            payment.setLockedUntil(null);
            paymentRepository.saveAndFlush(payment);
            return Optional.empty();
        }
        if (payment.getLockedUntil() == null || !payment.getLockedUntil().equals(claimed.lockedUntil())) {
            log.warn("Lost reconciliation lease ownership for payment {}", claimed.paymentId());
            return Optional.empty();
        }

        Instant now = currentMillis();
        switch (statusResult.outcome()) {
            case SUCCEEDED -> {
                PaymentCompletionResult completion = applyPaymentSucceededLocked(
                        expectation,
                        payment,
                        statusResult.providerPaymentId(),
                        statusResult.transactionReference(),
                        null,
                        "PaymentReconcileSuccess",
                        correlationId,
                        now
                );
                return Optional.ofNullable(completion.refundIdToExecute());
            }
            case FAILED -> {
                applyPaymentFailedLocked(
                        expectation,
                        payment,
                        statusResult.providerPaymentId(),
                        statusResult.failureReason(),
                        correlationId,
                        now
                );
                return Optional.empty();
            }
            case NOT_FOUND -> {
                boolean expectationTerminal = expectation != null
                        && (expectation.getStatus() == PaymentExpectationStatus.CANCELLED
                        || expectation.getStatus() == PaymentExpectationStatus.EXPIRED
                        || expectation.getStatus() == PaymentExpectationStatus.FAILED);
                boolean initiatedGraceElapsed = payment.getStatus() == PaymentStatus.INITIATED
                        && payment.getCreatedAt() != null
                        && !payment.getCreatedAt().plusMillis(Math.max(staleProcessingMs, 500L)).isAfter(now);
                if (expectationTerminal || initiatedGraceElapsed) {
                    applyPaymentFailedLocked(
                            expectation,
                            payment,
                            statusResult.providerPaymentId(),
                            "Payment was never registered with provider",
                            correlationId,
                            now
                    );
                    return Optional.empty();
                }
                recordReconcileRetryOrFailLocked(expectation, payment, claimed.lockedUntil(),
                        "Payment not yet visible at provider", initialBackoffMs, maxBackoffMs, correlationId, now);
                return Optional.empty();
            }
            case PROCESSING -> {
                if (statusResult.providerPaymentId() != null && !statusResult.providerPaymentId().isBlank()) {
                    payment.setProviderPaymentId(statusResult.providerPaymentId().trim());
                }
                recordReconcileRetryOrFailLocked(expectation, payment, claimed.lockedUntil(),
                        "Payment still processing at provider", initialBackoffMs, maxBackoffMs, correlationId, now);
                return Optional.empty();
            }
        }
        return Optional.empty();
    }

    @Transactional
    public void recordPaymentReconcileTransientError(
            ClaimedPaymentReconcile claimed,
            String errorMessage,
            long initialBackoffMs,
            long maxBackoffMs,
            String correlationId
    ) {
        PaymentExpectation expectation = expectationRepository.findForUpdateByBookingId(claimed.bookingId()).orElse(null);
        Payment payment = paymentRepository.findForUpdateById(claimed.paymentId()).orElse(null);
        if (payment == null
                || (payment.getStatus() != PaymentStatus.INITIATED && payment.getStatus() != PaymentStatus.PROCESSING)
                || payment.getLockedUntil() == null
                || !payment.getLockedUntil().equals(claimed.lockedUntil())) {
            return;
        }
        recordReconcileRetryOrFailLocked(
                expectation,
                payment,
                claimed.lockedUntil(),
                errorMessage,
                initialBackoffMs,
                maxBackoffMs,
                correlationId,
                currentMillis()
        );
    }

    @Transactional
    public RefundClaimBatch claimDueRefundBatch(int batchSize, long leaseDurationMs) {
        Instant now = currentMillis();
        Instant leaseUntil = now.plusMillis(Math.max(leaseDurationMs, 1000L));
        int effectiveBatchSize = Math.max(batchSize, 1);
        List<ClaimedRefundTask> claimed = new ArrayList<>();

        // Claim final-attempt expired PROCESSING leases into a verify-only pass so a crash after external
        // refund completion never marks a succeeded refund as FAILED without consulting the provider first.
        List<Refund> finalExpired = refundRepository.claimExpiredLeasesAtMaxRetriesBatch(now, effectiveBatchSize);
        for (Refund refund : finalExpired) {
            refund.setLockedUntil(leaseUntil);
            Payment payment = paymentRepository.findById(refund.getPaymentId()).orElse(null);
            claimed.add(new ClaimedRefundTask(
                    refund.getId(),
                    refund.getPaymentId(),
                    refund.getBookingId(),
                    refund.getIdempotencyKey(),
                    payment != null ? payment.getProviderPaymentId() : null,
                    refund.getProviderRefundId(),
                    payment != null ? payment.getTransactionReference() : null,
                    refund.getAmount(),
                    refund.getCurrency(),
                    refund.getReason(),
                    refund.getRetryCount(),
                    refund.getMaxRetries(),
                    leaseUntil,
                    true,
                    true
            ));
        }
        if (!finalExpired.isEmpty()) {
            refundRepository.saveAllAndFlush(finalExpired);
        }

        int requeued = refundRepository.requeueExpiredLeases(now);
        int remaining = Math.max(0, effectiveBatchSize - claimed.size());
        if (remaining > 0) {
            List<Refund> batch = refundRepository.claimDuePendingBatch(now, remaining);
            for (Refund refund : batch) {
                refund.setStatus(RefundStatus.PROCESSING);
                refund.setLockedUntil(leaseUntil);
                Payment payment = paymentRepository.findById(refund.getPaymentId()).orElse(null);
                claimed.add(new ClaimedRefundTask(
                        refund.getId(),
                        refund.getPaymentId(),
                        refund.getBookingId(),
                        refund.getIdempotencyKey(),
                        payment != null ? payment.getProviderPaymentId() : null,
                        refund.getProviderRefundId(),
                        payment != null ? payment.getTransactionReference() : null,
                        refund.getAmount(),
                        refund.getCurrency(),
                        refund.getReason(),
                        refund.getRetryCount(),
                        refund.getMaxRetries(),
                        leaseUntil,
                        refund.getRetryCount() > 0,
                        false
                ));
            }
            if (!batch.isEmpty()) {
                refundRepository.saveAllAndFlush(batch);
            }
        }
        return new RefundClaimBatch(claimed, 0, requeued);
    }

    @Transactional
    public Optional<ClaimedRefundTask> claimSingleRefundForImmediateExecution(UUID refundId, long leaseDurationMs) {
        Instant now = currentMillis();
        Refund refund = refundRepository.findForUpdateById(refundId).orElse(null);
        if (refund == null || refund.getStatus() != RefundStatus.PENDING) {
            return Optional.empty();
        }
        Instant leaseUntil = now.plusMillis(Math.max(leaseDurationMs, 1000L));
        refund.setStatus(RefundStatus.PROCESSING);
        refund.setLockedUntil(leaseUntil);
        Refund saved = refundRepository.saveAndFlush(refund);
        Payment payment = paymentRepository.findById(saved.getPaymentId()).orElse(null);
        return Optional.of(new ClaimedRefundTask(
                saved.getId(),
                saved.getPaymentId(),
                saved.getBookingId(),
                saved.getIdempotencyKey(),
                payment != null ? payment.getProviderPaymentId() : null,
                saved.getProviderRefundId(),
                payment != null ? payment.getTransactionReference() : null,
                saved.getAmount(),
                saved.getCurrency(),
                saved.getReason(),
                saved.getRetryCount(),
                saved.getMaxRetries(),
                leaseUntil,
                saved.getRetryCount() > 0,
                false
        ));
    }

    @Transactional
    public boolean completeRefundSuccess(
            ClaimedRefundTask task,
            String providerRefundId,
            String refundReference,
            String correlationId
    ) {
        Instant now = currentMillis();
        int updated = refundRepository.markSucceededIfProcessingOwned(
                task.refundId(),
                task.lockedUntil(),
                trimOrNull(providerRefundId, 128),
                trimOrNull(refundReference, 64),
                now
        );
        if (updated == 0) {
            log.warn("Lost lease ownership on refund {} before marking SUCCEEDED", task.refundId());
            return false;
        }

        Payment payment = paymentRepository.findById(task.paymentId()).orElse(null);
        String bookingReference = payment != null ? payment.getBookingReference() : task.bookingId().toString();
        UUID userId = payment != null ? payment.getUserId() : null;
        String userEmail = payment != null ? payment.getUserEmail() : null;

        PaymentRefundedPayload refundedEvent = new PaymentRefundedPayload(
                task.refundId(),
                task.paymentId(),
                task.bookingId(),
                bookingReference,
                userId,
                userEmail,
                task.amount(),
                task.currency(),
                refundReference,
                task.reason(),
                now
        );
        outboxWriter.enqueue(
                "Refund",
                task.bookingId().toString(),
                "PaymentRefundedEvent",
                KafkaTopicConfig.PAYMENT_REFUNDED_TOPIC,
                correlationId,
                refundedEvent
        );
        incrementCounter("screenly.payment.refund.succeeded", "provider",
                payment != null ? payment.getProviderName() : "unknown");
        return true;
    }

    @Transactional
    public RefundAttemptOutcome recordRefundRetryOrPermanentFailure(
            ClaimedRefundTask task,
            boolean permanentFailure,
            long initialBackoffMs,
            long maxBackoffMs,
            String errorMessage
    ) {
        Instant now = currentMillis();
        int attempts = task.retryCount() + 1;
        boolean exhausted = permanentFailure || attempts >= task.maxRetries();
        RefundStatus nextStatus = exhausted ? RefundStatus.FAILED : RefundStatus.PENDING;
        Instant nextAttemptAt = exhausted
                ? now
                : now.plusMillis(computeExponentialBackoff(attempts, initialBackoffMs, maxBackoffMs));
        String truncated = truncateError(errorMessage);

        int updated = refundRepository.markRetryOrFailedIfProcessingOwned(
                task.refundId(),
                task.lockedUntil(),
                nextStatus,
                attempts,
                nextAttemptAt,
                now,
                truncated
        );
        if (updated == 0) {
            return new RefundAttemptOutcome(false, nextStatus, task.retryCount());
        }
        return new RefundAttemptOutcome(true, nextStatus, attempts);
    }

    private Optional<UUID> applyTerminalExpectationAndTriggerRefundIfPaid(
            PaymentExpectation expectation,
            PaymentExpectationStatus terminalStatus,
            UUID eventId,
            String eventType,
            String reason,
            Instant terminalAt,
            String providerName,
            Instant now
    ) {
        if (expectation.getStatus() == PaymentExpectationStatus.OPEN
                || expectation.getStatus() == PaymentExpectationStatus.PAID
                || expectation.getStatus() == PaymentExpectationStatus.FAILED) {
            expectation.setStatus(terminalStatus);
            expectation.setTerminalEventType(eventType);
            expectation.setTerminalReason(reason);
            expectation.setTerminalAt(terminalAt);
            expectationRepository.saveAndFlush(expectation);
        }

        Payment payment = paymentRepository.findForUpdateByBookingId(expectation.getBookingId()).orElse(null);
        if (payment == null || payment.getStatus() != PaymentStatus.SUCCEEDED) {
            return Optional.empty();
        }

        return ensureRefundIfExpectationTerminal(
                expectation,
                payment,
                eventId,
                eventType,
                reason,
                now
        );
    }

    private PaymentCompletionResult applyPaymentSucceededLocked(
            PaymentExpectation expectation,
            Payment payment,
            String providerPaymentId,
            String transactionReference,
            UUID sourceEventId,
            String sourceEventType,
            String correlationId,
            Instant now
    ) {
        if (transactionReference == null || transactionReference.isBlank()) {
            throw new IllegalStateException("Successful payment requires non-blank transactionReference");
        }
        boolean wasAlreadyFailed = payment.getStatus() == PaymentStatus.FAILED;
        String priorFailureReason = payment.getFailureReason();
        boolean expectationTerminal = expectation != null && (
                expectation.getStatus() == PaymentExpectationStatus.CANCELLED
                        || expectation.getStatus() == PaymentExpectationStatus.EXPIRED
                        || expectation.getStatus() == PaymentExpectationStatus.FAILED
        );
        boolean lateSuccessRequiresRefund = wasAlreadyFailed || expectationTerminal;

        payment.setStatus(PaymentStatus.SUCCEEDED);
        if (providerPaymentId != null && !providerPaymentId.isBlank()) {
            payment.setProviderPaymentId(providerPaymentId.trim());
        }
        payment.setTransactionReference(transactionReference.trim());
        payment.setPaidAt(now);
        if (wasAlreadyFailed) {
            payment.setFailureReason(truncateReason(
                    "Late provider success after prior failure: "
                            + (priorFailureReason != null ? priorFailureReason : "Payment failed"),
                    "Late provider success after prior failure"
            ));
        } else if (expectationTerminal) {
            payment.setFailureReason(truncateReason(
                    "Late provider success after booking became " + expectation.getStatus(),
                    "Late provider success after booking became terminal"
            ));
        } else {
            payment.setFailureReason(null);
        }
        payment.setNextReconcileAt(null);
        payment.setLockedUntil(null);
        payment.setLastError(null);
        Payment saved = paymentRepository.saveAndFlush(payment);
        incrementCounter("screenly.payment.succeeded", "method", saved.getPaymentMethod().name());

        if (lateSuccessRequiresRefund) {
            String terminalLabel = expectation != null ? expectation.getStatus().name() : "FAILED";
            String reason = wasAlreadyFailed
                    ? "Automatic refund: late provider success after payment was marked FAILED"
                    : "Automatic refund: booking became " + terminalLabel + " before payment completion";
            Optional<UUID> refundId = ensureRefundForTerminalOrLateSuccess(
                    expectation,
                    saved,
                    sourceEventId,
                    sourceEventType,
                    reason,
                    wasAlreadyFailed,
                    now
            );
            incrementCounter("screenly.payment.late_success_refund_triggered", "expectation_status", terminalLabel);
            Refund refund = refundRepository.findByPaymentId(saved.getId()).orElse(null);
            return new PaymentCompletionResult(paymentMapper.toPaymentResponse(saved, refund), refundId.orElse(null));
        }

        if (expectation != null && expectation.getStatus() == PaymentExpectationStatus.OPEN) {
            expectation.setStatus(PaymentExpectationStatus.PAID);
            expectationRepository.saveAndFlush(expectation);
        }

        PaymentSuccessEvent successEvent = new PaymentSuccessEvent(
                saved.getId(),
                saved.getBookingId(),
                saved.getBookingReference(),
                saved.getUserId(),
                saved.getUserEmail(),
                saved.getAmount(),
                saved.getCurrency(),
                saved.getTransactionReference(),
                saved.getPaidAt()
        );
        outboxWriter.enqueue(
                "Payment",
                saved.getBookingId().toString(),
                "PaymentSuccessEvent",
                KafkaTopics.PAYMENT_SUCCESS,
                correlationId,
                successEvent
        );
        return new PaymentCompletionResult(paymentMapper.toPaymentResponse(saved, null), null);
    }

    private PaymentCompletionResult applyPaymentFailedLocked(
            PaymentExpectation expectation,
            Payment payment,
            String providerPaymentId,
            String failureReason,
            String correlationId,
            Instant now
    ) {
        if (payment.getStatus() == PaymentStatus.SUCCEEDED) {
            Refund existingRefund = refundRepository.findByPaymentId(payment.getId()).orElse(null);
            return new PaymentCompletionResult(paymentMapper.toPaymentResponse(payment, existingRefund), null);
        }
        String effectiveReason = truncateReason(failureReason, "Payment failed");
        payment.setStatus(PaymentStatus.FAILED);
        if (providerPaymentId != null && !providerPaymentId.isBlank()) {
            payment.setProviderPaymentId(providerPaymentId.trim());
        }
        payment.setFailureReason(effectiveReason);
        payment.setFailedAt(now);
        payment.setNextReconcileAt(null);
        payment.setLockedUntil(null);
        payment.setLastError(truncateError(effectiveReason));
        Payment saved = paymentRepository.saveAndFlush(payment);
        incrementCounter("screenly.payment.failed", "method", saved.getPaymentMethod().name());

        if (expectation != null && expectation.getStatus() == PaymentExpectationStatus.OPEN) {
            expectation.setStatus(PaymentExpectationStatus.FAILED);
            expectation.setTerminalEventType("PaymentFailedEvent");
            expectation.setTerminalReason(effectiveReason);
            expectation.setTerminalAt(now);
            expectationRepository.saveAndFlush(expectation);
        }

        PaymentFailedEvent failedEvent = new PaymentFailedEvent(
                saved.getId(),
                saved.getBookingId(),
                saved.getBookingReference(),
                saved.getUserId(),
                saved.getUserEmail(),
                saved.getAmount(),
                saved.getCurrency(),
                effectiveReason,
                saved.getFailedAt()
        );
        outboxWriter.enqueue(
                "Payment",
                saved.getBookingId().toString(),
                "PaymentFailedEvent",
                KafkaTopics.PAYMENT_FAILED,
                correlationId,
                failedEvent
        );
        return new PaymentCompletionResult(paymentMapper.toPaymentResponse(saved, null), null);
    }

    private void recordReconcileRetryOrFailLocked(
            PaymentExpectation expectation,
            Payment payment,
            Instant expectedLockedUntil,
            String errorMessage,
            long initialBackoffMs,
            long maxBackoffMs,
            String correlationId,
            Instant now
    ) {
        int attempts = payment.getReconcileAttempts() + 1;
        if (attempts >= payment.getMaxReconcileAttempts()) {
            payment.setReconcileAttempts(attempts);
            applyPaymentFailedLocked(
                    expectation,
                    payment,
                    payment.getProviderPaymentId(),
                    "Payment reconciliation exhausted retries: " + truncateReason(errorMessage, "Provider timeout"),
                    correlationId,
                    now
            );
            return;
        }
        Instant nextAt = now.plusMillis(computeExponentialBackoff(attempts, initialBackoffMs, maxBackoffMs));
        paymentRepository.updateReconcileRetryOrFailIfOwned(
                payment.getId(),
                expectedLockedUntil,
                PaymentStatus.PROCESSING,
                attempts,
                nextAt,
                truncateError(errorMessage),
                null,
                null,
                now
        );
    }

    private Optional<UUID> ensureRefundIfExpectationTerminal(
            PaymentExpectation expectation,
            Payment payment,
            UUID triggerEventId,
            String triggerEventType,
            String reason,
            Instant now
    ) {
        return ensureRefundForTerminalOrLateSuccess(
                expectation, payment, triggerEventId, triggerEventType, reason, false, now
        );
    }

    private Optional<UUID> ensureRefundForTerminalOrLateSuccess(
            PaymentExpectation expectation,
            Payment payment,
            UUID triggerEventId,
            String triggerEventType,
            String reason,
            boolean forceForLateSuccess,
            Instant now
    ) {
        if (payment == null || payment.getStatus() != PaymentStatus.SUCCEEDED) {
            return Optional.empty();
        }
        boolean terminalExpectation = expectation != null && (
                expectation.getStatus() == PaymentExpectationStatus.CANCELLED
                        || expectation.getStatus() == PaymentExpectationStatus.EXPIRED
                        || expectation.getStatus() == PaymentExpectationStatus.FAILED
        );
        if (!forceForLateSuccess && !terminalExpectation) {
            return Optional.empty();
        }

        UUID candidateId = UUID.randomUUID();
        String refundKey = "refund-" + payment.getId();
        int inserted = refundRepository.insertIfAbsent(
                candidateId,
                payment.getId(),
                payment.getBookingId(),
                payment.getUserId(),
                refundKey,
                payment.getAmount(),
                payment.getCurrency(),
                truncateReason(reason, "Booking cancelled or expired after payment"),
                triggerEventId,
                trimOrNull(triggerEventType, 128),
                payment.getProviderName(),
                Math.max(maxRefundRetries, 1),
                now
        );
        entityManager.flush();
        if (inserted > 0) {
            return Optional.of(candidateId);
        }

        Refund existing = refundRepository.findByBookingId(payment.getBookingId()).orElse(null);
        if (existing != null && existing.getStatus() == RefundStatus.PENDING) {
            return Optional.of(existing.getId());
        }
        return Optional.empty();
    }

    private void validateBookingCreatedPayload(BookingCreatedEvent payload) {
        if (payload == null) {
            throw new IllegalArgumentException("BookingCreatedEvent payload must not be null");
        }
        if (payload.bookingId() == null) {
            throw new IllegalArgumentException("BookingCreatedEvent is missing bookingId");
        }
        if (payload.bookingReference() == null || payload.bookingReference().isBlank()
                || payload.bookingReference().trim().length() > 32) {
            throw new IllegalArgumentException("BookingCreatedEvent has invalid bookingReference");
        }
        if (payload.userId() == null) {
            throw new IllegalArgumentException("BookingCreatedEvent is missing userId");
        }
        InternalIdentityAssertionService.normalizeAndValidateEmail(payload.userEmail());
        if (payload.showId() == null) {
            throw new IllegalArgumentException("BookingCreatedEvent is missing showId");
        }
        normalizeSeatNumbers(payload.seatNumbers());
        if (payload.totalAmount() == null || payload.totalAmount().compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("BookingCreatedEvent totalAmount must be greater than zero");
        }
        normalizeCurrency(payload.currency());
        if (payload.expiresAt() == null) {
            throw new IllegalArgumentException("BookingCreatedEvent is missing expiresAt");
        }
    }

    private static List<String> normalizeSeatNumbers(List<String> rawSeats) {
        if (rawSeats == null || rawSeats.isEmpty()) {
            throw new IllegalArgumentException("BookingCreatedEvent must include at least one seatNumber");
        }
        Set<String> deduplicated = new LinkedHashSet<>();
        for (String seat : rawSeats) {
            if (seat == null || seat.isBlank() || seat.trim().length() > 16) {
                throw new IllegalArgumentException("BookingCreatedEvent contains invalid seat number");
            }
            deduplicated.add(seat.trim());
        }
        return List.copyOf(deduplicated);
    }

    private static List<String> normalizeSeatNumbersSafe(List<String> rawSeats) {
        if (rawSeats == null || rawSeats.isEmpty()) {
            return List.of();
        }
        Set<String> deduplicated = new LinkedHashSet<>();
        for (String seat : rawSeats) {
            if (seat != null && !seat.isBlank() && seat.trim().length() <= 16) {
                deduplicated.add(seat.trim());
            }
        }
        return List.copyOf(deduplicated);
    }

    private static String normalizeCurrency(String rawCurrency) {
        if (rawCurrency == null || rawCurrency.isBlank() || rawCurrency.trim().length() > 10) {
            throw new IllegalArgumentException("Currency must be non-blank and at most 10 characters");
        }
        return rawCurrency.trim().toUpperCase(Locale.ROOT);
    }

    private static String resolveEventType(String rawType, String fallback) {
        return (rawType != null && !rawType.isBlank()) ? rawType.trim() : fallback;
    }

    private static long computeExponentialBackoff(int attempts, long initialBackoffMs, long maxBackoffMs) {
        long shift = Math.min(Math.max(attempts - 1, 0), 10);
        long delay = Math.max(initialBackoffMs, 500L) << shift;
        return Math.min(delay, Math.max(maxBackoffMs, initialBackoffMs));
    }

    private static String trimOrNull(String value, int maxLen) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim();
        return trimmed.length() > maxLen ? trimmed.substring(0, maxLen) : trimmed;
    }

    private static String truncateReason(String value, String fallback) {
        String resolved = (value == null || value.isBlank()) ? fallback : value.trim();
        return resolved.length() > 255 ? resolved.substring(0, 255) : resolved;
    }

    private static String truncateError(String error) {
        if (error == null || error.isBlank()) {
            return "Unknown error";
        }
        String trimmed = error.trim();
        return trimmed.length() > 500 ? trimmed.substring(0, 500) : trimmed;
    }

    private void incrementCounter(String name, String tagKey, String tagValue) {
        MeterRegistry registry = meterRegistryProvider != null ? meterRegistryProvider.getIfAvailable() : null;
        if (registry != null) {
            Counter.builder(name)
                    .tag(tagKey, tagValue != null ? tagValue : "unknown")
                    .register(registry)
                    .increment();
        }
    }

    private static Instant currentMillis() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }
}
