package com.screenly.payment.controller;

import com.screenly.common.dto.ApiResponse;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.payment.dto.request.TriggerRefundRequest;
import com.screenly.payment.dto.response.PaymentStatusSummaryResponse;
import com.screenly.payment.service.PaymentService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * Internal service-to-service endpoints protected strictly by ROLE_INTERNAL_SERVICE (X-Internal-Service-Auth).
 */
@RestController
@RequestMapping("/api/payments/internal")
@RequiredArgsConstructor
public class InternalPaymentController {

    private final PaymentService paymentService;

    @GetMapping("/bookings/{bookingId}")
    public ResponseEntity<ApiResponse<PaymentStatusSummaryResponse>> getBookingPaymentSummary(
            @PathVariable UUID bookingId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        return ResponseEntity.ok(ApiResponse.ok(
                paymentService.getInternalBookingPaymentSummary(bookingId),
                "Internal payment status summary fetched",
                correlationId
        ));
    }

    @PostMapping("/bookings/{bookingId}/refund")
    public ResponseEntity<ApiResponse<PaymentStatusSummaryResponse>> triggerRefund(
            @PathVariable UUID bookingId,
            @Valid @RequestBody(required = false) TriggerRefundRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        String reason = request != null ? request.reason() : null;
        boolean retryIfFailed = request != null && Boolean.TRUE.equals(request.retryIfFailed());
        PaymentStatusSummaryResponse summary =
                paymentService.triggerInternalRefund(bookingId, reason, retryIfFailed, correlationId);
        String message = "Refund processing ensured";
        if (summary.payment() != null && summary.payment().refund() != null) {
            message = switch (summary.payment().refund().status()) {
                case SUCCEEDED -> "Refund already completed";
                case PROCESSING -> "Refund already in progress";
                case PENDING -> "Refund queued for processing";
                case FAILED -> "Refund attempt failed and requires explicit retry";
            };
        }
        return ResponseEntity.ok(ApiResponse.ok(summary, message, correlationId));
    }
}
