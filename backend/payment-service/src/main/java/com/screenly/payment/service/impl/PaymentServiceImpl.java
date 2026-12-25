package com.screenly.payment.service.impl;

import com.screenly.common.dto.PageResponse;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ForbiddenException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.exception.UnauthorizedException;
import com.screenly.payment.client.PaymentGatewayProvider;
import com.screenly.payment.config.PaymentCallbackSignatureService;
import com.screenly.payment.dto.request.InitiatePaymentRequest;
import com.screenly.payment.dto.request.ProviderCallbackRequest;
import com.screenly.payment.dto.response.PaymentResponse;
import com.screenly.payment.dto.response.PaymentStatusSummaryResponse;
import com.screenly.payment.entity.Payment;
import com.screenly.payment.entity.PaymentExpectation;
import com.screenly.payment.entity.Refund;
import com.screenly.payment.exception.PaymentProviderProtocolException;
import com.screenly.payment.exception.PaymentProviderTransientException;
import com.screenly.payment.mapper.PaymentMapper;
import com.screenly.payment.repository.PaymentExpectationRepository;
import com.screenly.payment.repository.PaymentRepository;
import com.screenly.payment.repository.RefundRepository;
import com.screenly.payment.service.PaymentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentServiceImpl implements PaymentService {

    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;
    private static final int MAX_PAGE_SIZE = 50;
    private static final Map<String, String> ALLOWED_SORT_FIELDS = Map.of(
            "createdAt", "createdAt",
            "updatedAt", "updatedAt",
            "amount", "amount",
            "status", "status"
    );

    private final PaymentTransactionService transactionService;
    private final PaymentGatewayProvider paymentGatewayProvider;
    private final PaymentCallbackSignatureService callbackSignatureService;
    private final RefundExecutor refundExecutor;
    private final PaymentExpectationRepository expectationRepository;
    private final PaymentRepository paymentRepository;
    private final RefundRepository refundRepository;
    private final PaymentMapper paymentMapper;

    @Value("${screenly.payment.reconcile.initial-backoff-ms:5000}")
    private long reconcileInitialBackoffMs = 5000L;

    @Override
    public InitiatePaymentResult initiatePayment(
            InitiatePaymentRequest request,
            UUID userId,
            boolean isAdmin,
            String rawIdempotencyKey,
            String correlationId
    ) {
        if (userId == null) {
            throw new UnauthorizedException("Authenticated user identifier is missing");
        }
        String idempotencyKey = normalizeAndValidateIdempotencyKey(rawIdempotencyKey);
        String requestHash = computeRequestHash(request);

        PaymentTransactionService.BeginPaymentResult begin;
        try {
            begin = transactionService.beginPaymentInitiation(
                    request.bookingId(),
                    userId,
                    isAdmin,
                    idempotencyKey,
                    requestHash,
                    request.paymentMethod(),
                    request.amount(),
                    request.currency(),
                    paymentGatewayProvider.providerName()
            );
        } catch (DataIntegrityViolationException ex) {
            Optional<Payment> existingByKey = paymentRepository.findByUserIdAndIdempotencyKey(userId, idempotencyKey);
            if (existingByKey.isPresent()) {
                Payment existing = existingByKey.get();
                if (!existing.getBookingId().equals(request.bookingId())
                        || !existing.getRequestHash().equals(requestHash)) {
                    throw new ConflictException(
                            "IDEMPOTENCY_KEY_REUSED",
                            "Idempotency-Key was already used with different payment parameters"
                    );
                }
                Refund refund = refundRepository.findByPaymentId(existing.getId()).orElse(null);
                return new InitiatePaymentResult(paymentMapper.toPaymentResponse(existing, refund), true);
            }
            throw new ConflictException("PAYMENT_ALREADY_EXISTS", "A payment already exists for this booking");
        }

        if (begin.replayed()) {
            return new InitiatePaymentResult(begin.existingResponse(), true);
        }

        // External payment gateway invocation executes strictly outside database transactions.
        PaymentGatewayProvider.ProviderChargeResult chargeResult;
        try {
            chargeResult = paymentGatewayProvider.initiatePayment(new PaymentGatewayProvider.ProviderChargeRequest(
                    begin.paymentId(),
                    begin.bookingId(),
                    begin.bookingReference(),
                    begin.providerRequestKey(),
                    begin.amount(),
                    begin.currency(),
                    begin.paymentMethod(),
                    begin.userEmail(),
                    correlationId,
                    request.simulationScenario()
            ));
            validateChargeResult(begin.amount(), begin.currency(), chargeResult);
        } catch (PaymentProviderTransientException ex) {
            log.warn("Provider transient failure/timeout on payment {} (booking {}); marking PROCESSING for reconciliation: {}",
                    begin.paymentId(), begin.bookingId(), ex.getMessage());
            PaymentResponse uncertainResponse = transactionService.markPaymentUncertainForReconciliation(
                    begin.paymentId(),
                    ex.getMessage(),
                    reconcileInitialBackoffMs
            );
            return new InitiatePaymentResult(uncertainResponse, false);
        } catch (PaymentProviderProtocolException ex) {
            log.error("Provider protocol violation on payment {} (booking {}); marking PROCESSING for reconciliation: {}",
                    begin.paymentId(), begin.bookingId(), ex.getMessage());
            transactionService.markPaymentUncertainForReconciliation(
                    begin.paymentId(),
                    ex.getMessage(),
                    reconcileInitialBackoffMs
            );
            throw ex;
        }

        PaymentTransactionService.PaymentCompletionResult completion =
                transactionService.applyProviderChargeResult(begin.paymentId(), chargeResult, correlationId);
        if (completion.refundIdToExecute() != null) {
            refundExecutor.executeImmediateRefund(completion.refundIdToExecute(), correlationId);
            return new InitiatePaymentResult(loadCurrentPaymentResponse(begin.paymentId()), false);
        }
        return new InitiatePaymentResult(completion.response(), false);
    }

    @Override
    public PaymentResponse handleProviderCallback(
            ProviderCallbackRequest request,
            String signature,
            String timestamp,
            String correlationId
    ) {
        callbackSignatureService.verify(
                signature,
                timestamp,
                request.callbackId(),
                request.providerPaymentId(),
                request.bookingId(),
                request.status(),
                request.amount(),
                request.currency()
        );

        PaymentTransactionService.PaymentCompletionResult completion =
                transactionService.processProviderCallback(
                        request,
                        paymentGatewayProvider.providerName(),
                        correlationId
                );
        if (completion.refundIdToExecute() != null) {
            refundExecutor.executeImmediateRefund(completion.refundIdToExecute(), correlationId);
            return loadCurrentPaymentResponse(completion.response().id());
        }
        return completion.response();
    }

    @Override
    @Transactional(readOnly = true)
    public PaymentResponse getPaymentById(UUID paymentId, UUID actorUserId, boolean isAdmin) {
        Payment payment = paymentRepository.findById(paymentId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment not found: " + paymentId));
        if (!isAdmin && !payment.getUserId().equals(actorUserId)) {
            throw new ForbiddenException("You do not have permission to view this payment");
        }
        Refund refund = refundRepository.findByPaymentId(payment.getId()).orElse(null);
        return paymentMapper.toPaymentResponse(payment, refund);
    }

    @Override
    @Transactional(readOnly = true)
    public PaymentResponse getPaymentByBookingId(UUID bookingId, UUID actorUserId, boolean isAdmin) {
        Payment payment = paymentRepository.findByBookingId(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment not found for booking: " + bookingId));
        if (!isAdmin && !payment.getUserId().equals(actorUserId)) {
            throw new ForbiddenException("You do not have permission to view this payment");
        }
        Refund refund = refundRepository.findByPaymentId(payment.getId()).orElse(null);
        return paymentMapper.toPaymentResponse(payment, refund);
    }

    @Override
    @Transactional(readOnly = true)
    public PageResponse<PaymentResponse> listUserPayments(
            UUID userId,
            int page,
            int size,
            String sortBy,
            String sortDir
    ) {
        if (page < 0) {
            throw new BadRequestException("INVALID_PAGINATION", "Page index must not be negative");
        }
        if (size < 1 || size > MAX_PAGE_SIZE) {
            throw new BadRequestException("INVALID_PAGINATION", "Page size must be between 1 and " + MAX_PAGE_SIZE);
        }

        String requestedSortBy = (sortBy != null && !sortBy.isBlank()) ? sortBy.trim() : "createdAt";
        String mappedSortField = ALLOWED_SORT_FIELDS.get(requestedSortBy);
        if (mappedSortField == null) {
            throw new BadRequestException("INVALID_SORT", "Unsupported sortBy field: " + requestedSortBy);
        }

        String requestedSortDir = (sortDir != null && !sortDir.isBlank()) ? sortDir.trim().toLowerCase(Locale.ROOT) : "desc";
        Sort.Direction direction;
        if ("asc".equals(requestedSortDir)) {
            direction = Sort.Direction.ASC;
        } else if ("desc".equals(requestedSortDir)) {
            direction = Sort.Direction.DESC;
        } else {
            throw new BadRequestException("INVALID_SORT", "Unsupported sortDir value: " + sortDir);
        }

        Sort sort = Sort.by(direction, mappedSortField).and(Sort.by(direction, "id"));
        Page<Payment> pageResult = paymentRepository.findAllByUserId(userId, PageRequest.of(page, size, sort));
        List<Payment> payments = pageResult.getContent();
        Map<UUID, Refund> refundByPaymentId = payments.isEmpty()
                ? Map.of()
                : refundRepository.findByPaymentIdIn(payments.stream().map(Payment::getId).toList())
                        .stream()
                        .collect(Collectors.toMap(Refund::getPaymentId, Function.identity()));

        List<PaymentResponse> content = payments.stream()
                .map(p -> paymentMapper.toPaymentResponse(p, refundByPaymentId.get(p.getId())))
                .toList();

        return new PageResponse<>(
                content,
                pageResult.getNumber(),
                pageResult.getSize(),
                pageResult.getTotalElements(),
                pageResult.getTotalPages(),
                pageResult.isLast()
        );
    }

    @Override
    @Transactional(readOnly = true)
    public PaymentStatusSummaryResponse getInternalBookingPaymentSummary(UUID bookingId) {
        PaymentExpectation expectation = expectationRepository.findById(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment expectation not found for booking: " + bookingId));
        Payment payment = paymentRepository.findByBookingId(bookingId).orElse(null);
        Refund refund = payment != null ? refundRepository.findByPaymentId(payment.getId()).orElse(null) : null;
        return paymentMapper.toSummaryResponse(expectation, payment, refund);
    }

    @Override
    public PaymentStatusSummaryResponse triggerInternalRefund(UUID bookingId, String reason, String correlationId) {
        return triggerInternalRefund(bookingId, reason, false, correlationId);
    }

    @Override
    public PaymentStatusSummaryResponse triggerInternalRefund(
            UUID bookingId,
            String reason,
            boolean retryIfFailed,
            String correlationId
    ) {
        Optional<UUID> refundId = transactionService.triggerInternalRefund(bookingId, reason, retryIfFailed);
        refundId.ifPresent(id -> refundExecutor.executeImmediateRefund(id, correlationId));
        return getInternalBookingPaymentSummary(bookingId);
    }

    private PaymentResponse loadCurrentPaymentResponse(UUID paymentId) {
        Payment payment = paymentRepository.findById(paymentId)
                .orElseThrow(() -> new ResourceNotFoundException("Payment not found: " + paymentId));
        Refund refund = refundRepository.findByPaymentId(payment.getId()).orElse(null);
        return paymentMapper.toPaymentResponse(payment, refund);
    }

    private static void validateChargeResult(
            BigDecimal expectedAmount,
            String expectedCurrency,
            PaymentGatewayProvider.ProviderChargeResult result
    ) {
        if (result == null || result.outcome() == null) {
            throw new PaymentProviderProtocolException("Provider returned null charge outcome");
        }
        if (result.outcome() == PaymentGatewayProvider.ChargeOutcome.SUCCEEDED) {
            if (result.transactionReference() == null || result.transactionReference().isBlank()) {
                throw new PaymentProviderProtocolException("Provider SUCCEEDED charge is missing transactionReference");
            }
            if (result.authorizedAmount() != null && result.authorizedAmount().compareTo(expectedAmount) != 0) {
                throw new PaymentProviderProtocolException("Provider authorized amount does not match booking total");
            }
            if (result.authorizedCurrency() != null && !result.authorizedCurrency().isBlank()
                    && !result.authorizedCurrency().trim().equalsIgnoreCase(expectedCurrency)) {
                throw new PaymentProviderProtocolException("Provider authorized currency does not match booking currency");
            }
        }
        if (result.outcome() == PaymentGatewayProvider.ChargeOutcome.PROCESSING
                && (result.providerPaymentId() == null || result.providerPaymentId().isBlank())) {
            throw new PaymentProviderProtocolException("Provider PROCESSING charge is missing providerPaymentId");
        }
    }

    private static String normalizeAndValidateIdempotencyKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw new BadRequestException("IDEMPOTENCY_KEY_REQUIRED", "Idempotency-Key header is required");
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
            throw new BadRequestException(
                    "INVALID_IDEMPOTENCY_KEY",
                    "Idempotency-Key must not exceed " + MAX_IDEMPOTENCY_KEY_LENGTH + " characters"
            );
        }
        return trimmed;
    }

    private static String computeRequestHash(InitiatePaymentRequest request) {
        String amountStr = request.amount() != null ? request.amount().stripTrailingZeros().toPlainString() : "";
        String currencyStr = request.currency() != null ? request.currency().trim().toUpperCase(Locale.ROOT) : "";
        String raw = request.bookingId() + "|" + request.paymentMethod().name() + "|" + amountStr + "|" + currencyStr;
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(raw.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }
}
