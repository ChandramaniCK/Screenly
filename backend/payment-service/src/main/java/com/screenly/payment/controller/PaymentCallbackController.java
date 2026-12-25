package com.screenly.payment.controller;

import com.screenly.common.dto.ApiResponse;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.payment.dto.request.ProviderCallbackRequest;
import com.screenly.payment.dto.response.PaymentResponse;
import com.screenly.payment.service.PaymentService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Internal provider callback endpoint protected by ROLE_INTERNAL_SERVICE (X-Internal-Service-Auth)
 * and cryptographic HMAC callback signature verification (X-Provider-Signature + X-Provider-Timestamp).
 */
@RestController
@RequestMapping("/api/payments/callbacks")
@RequiredArgsConstructor
public class PaymentCallbackController {

    public static final String HEADER_PROVIDER_SIGNATURE = "X-Provider-Signature";
    public static final String HEADER_PROVIDER_TIMESTAMP = "X-Provider-Timestamp";

    private final PaymentService paymentService;

    @PostMapping("/provider")
    public ResponseEntity<ApiResponse<PaymentResponse>> receiveProviderCallback(
            @Valid @RequestBody ProviderCallbackRequest request,
            @RequestHeader(value = HEADER_PROVIDER_SIGNATURE, required = false) String signature,
            @RequestHeader(value = HEADER_PROVIDER_TIMESTAMP, required = false) String timestamp,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        PaymentResponse response = paymentService.handleProviderCallback(request, signature, timestamp, correlationId);
        return ResponseEntity.ok(ApiResponse.ok(response, "Provider callback processed", correlationId));
    }
}
