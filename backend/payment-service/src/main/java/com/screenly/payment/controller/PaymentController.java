package com.screenly.payment.controller;

import com.screenly.common.dto.ApiResponse;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.exception.UnauthorizedException;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.payment.dto.request.InitiatePaymentRequest;
import com.screenly.payment.dto.response.PaymentResponse;
import com.screenly.payment.entity.PaymentStatus;
import com.screenly.payment.service.PaymentService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * External authenticated endpoints (reached via API Gateway) for initiating and viewing payments.
 */
@Validated
@RestController
@RequestMapping("/api/payments")
@RequiredArgsConstructor
public class PaymentController {

    private final PaymentService paymentService;

    @PostMapping
    public ResponseEntity<ApiResponse<PaymentResponse>> initiatePayment(
            Authentication authentication,
            @Valid @RequestBody InitiatePaymentRequest request,
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        UUID userId = parseUserId(authentication);
        boolean isAdmin = hasAdminRole(authentication);
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);

        PaymentService.InitiatePaymentResult result = paymentService.initiatePayment(
                request,
                userId,
                isAdmin,
                idempotencyKey,
                correlationId
        );

        if (result.replayed()) {
            return ResponseEntity.ok(ApiResponse.ok(result.payment(), "Existing payment returned", correlationId));
        }
        if (result.payment().status() == PaymentStatus.PROCESSING) {
            return ResponseEntity.status(HttpStatus.ACCEPTED)
                    .body(ApiResponse.ok(result.payment(), "Payment accepted for processing", correlationId));
        }
        String message = result.payment().status() == PaymentStatus.SUCCEEDED
                ? "Payment processed successfully"
                : "Payment processed with failed outcome";
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.ok(result.payment(), message, correlationId));
    }

    @GetMapping
    public ResponseEntity<ApiResponse<PageResponse<PaymentResponse>>> listMyPayments(
            Authentication authentication,
            @RequestParam(defaultValue = "0") @Min(value = 0, message = "Page index must not be negative") int page,
            @RequestParam(defaultValue = "20")
            @Min(value = 1, message = "Page size must be at least 1")
            @Max(value = 50, message = "Page size must not exceed 50") int size,
            @RequestParam(required = false) String sortBy,
            @RequestParam(required = false) String sortDir,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        UUID userId = parseUserId(authentication);
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        PageResponse<PaymentResponse> resultPage = paymentService.listUserPayments(userId, page, size, sortBy, sortDir);
        return ResponseEntity.ok(ApiResponse.ok(resultPage, "Payments fetched successfully", correlationId));
    }

    @GetMapping("/{paymentId}")
    public ResponseEntity<ApiResponse<PaymentResponse>> getPaymentById(
            Authentication authentication,
            @PathVariable UUID paymentId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        UUID actorUserId = parseUserId(authentication);
        boolean isAdmin = hasAdminRole(authentication);
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        return ResponseEntity.ok(ApiResponse.ok(
                paymentService.getPaymentById(paymentId, actorUserId, isAdmin),
                "Payment fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/booking/{bookingId}")
    public ResponseEntity<ApiResponse<PaymentResponse>> getPaymentByBookingId(
            Authentication authentication,
            @PathVariable UUID bookingId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        UUID actorUserId = parseUserId(authentication);
        boolean isAdmin = hasAdminRole(authentication);
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        return ResponseEntity.ok(ApiResponse.ok(
                paymentService.getPaymentByBookingId(bookingId, actorUserId, isAdmin),
                "Payment fetched successfully",
                correlationId
        ));
    }

    private UUID parseUserId(Authentication authentication) {
        if (authentication == null || authentication.getName() == null) {
            throw new UnauthorizedException("Authenticated user identifier is missing");
        }
        try {
            return UUID.fromString(authentication.getName());
        } catch (IllegalArgumentException ex) {
            throw new UnauthorizedException("Authenticated user identifier is invalid");
        }
    }

    private boolean hasAdminRole(Authentication authentication) {
        if (authentication == null) {
            return false;
        }
        return authentication.getAuthorities().stream()
                .anyMatch(authority -> ("ROLE_" + SecurityHeaders.ROLE_ADMIN).equals(authority.getAuthority()));
    }
}
