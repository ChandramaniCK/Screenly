package com.screenly.booking.client;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.common.dto.ApiResponse;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.security.InternalServiceAssertionService;
import com.screenly.common.security.SecurityHeaders;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.util.UUID;

/**
 * Unidirectional internal HTTP client from booking-service to payment-service for durable refund coordination.
 * Authenticated strictly via X-Internal-Service-Auth (never called inside database transactions).
 */
@Slf4j
@Component
public class PaymentClient {

    private static final ObjectMapper ERROR_BODY_MAPPER = new ObjectMapper();
    private static final ParameterizedTypeReference<ApiResponse<PaymentSummaryPayload>> SUMMARY_RESPONSE_TYPE =
            new ParameterizedTypeReference<>() {};

    private final RestClient paymentRestClient;
    private final InternalServiceAssertionService serviceAssertionService;
    private final String serviceName;

    public PaymentClient(
            @Qualifier("paymentRestClient") RestClient paymentRestClient,
            InternalServiceAssertionService serviceAssertionService,
            @Value("${screenly.internal-service-auth.service-name:booking-service}") String serviceName
    ) {
        this.paymentRestClient = paymentRestClient;
        this.serviceAssertionService = serviceAssertionService;
        this.serviceName = InternalServiceAssertionService.normalizeServiceName(serviceName);
    }

    public RefundTriggerResult triggerRefund(UUID bookingId, String reason, String correlationId) {
        if (bookingId == null) {
            throw new IllegalArgumentException("bookingId is required to request a payment refund");
        }
        String path = "/api/payments/internal/bookings/" + bookingId + "/refund";
        try {
            ApiResponse<PaymentSummaryPayload> response = paymentRestClient.post()
                    .uri(path)
                    .contentType(MediaType.APPLICATION_JSON)
                    .headers(headers -> applyServiceHeaders(headers, "POST", path, correlationId))
                    .body(new TriggerRefundPayload(reason, false))
                    .retrieve()
                    .body(SUMMARY_RESPONSE_TYPE);

            if (response == null || !response.success() || response.data() == null) {
                throw new DownstreamServiceException("Payment Service returned an empty refund response");
            }
            PaymentView payment = response.data().payment();
            if (payment == null) {
                return new RefundTriggerResult(RefundTriggerOutcome.NO_PAYMENT, null, "No payment record found");
            }
            RefundView refund = payment.refund();
            if (refund == null || refund.status() == null) {
                throw new DownstreamServiceException("Payment Service returned 200 OK without refund status");
            }
            String normalized = refund.status().trim().toUpperCase();
            return switch (normalized) {
                case "SUCCEEDED" -> new RefundTriggerResult(RefundTriggerOutcome.SUCCEEDED, normalized, null);
                case "PENDING", "PROCESSING" -> new RefundTriggerResult(RefundTriggerOutcome.QUEUED_OR_IN_PROGRESS, normalized, null);
                case "FAILED" -> new RefundTriggerResult(
                        RefundTriggerOutcome.FAILED_REQUIRES_MANUAL_RETRY,
                        normalized,
                        refund.lastError() != null ? refund.lastError() : "Refund failed in payment-service"
                );
                default -> throw new DownstreamServiceException("Payment Service returned unknown refund status: " + refund.status());
            };
        } catch (HttpClientErrorException ex) {
            if (ex.getStatusCode() == HttpStatus.NOT_FOUND) {
                return new RefundTriggerResult(RefundTriggerOutcome.NOT_FOUND, null, "Payment expectation or payment not found");
            }
            if (ex.getStatusCode() == HttpStatus.CONFLICT) {
                String errorCode = extractErrorCode(ex);
                if ("REFUND_FAILED_REQUIRES_RETRY".equals(errorCode)) {
                    return new RefundTriggerResult(
                            RefundTriggerOutcome.FAILED_REQUIRES_MANUAL_RETRY,
                            "FAILED",
                            extractErrorMessage(ex, "Previous refund attempt failed and requires manual retry")
                    );
                }
                if ("PAYMENT_NOT_REFUNDABLE".equals(errorCode)) {
                    return new RefundTriggerResult(
                            RefundTriggerOutcome.NOT_REFUNDABLE,
                            null,
                            extractErrorMessage(ex, "Payment is not in a refundable state")
                    );
                }
                throw new DownstreamServiceException("Payment Service returned conflict " + errorCode, ex);
            }
            if (ex.getStatusCode() == HttpStatus.BAD_REQUEST) {
                throw new BadRequestException("INVALID_REFUND_REQUEST", "Payment Service rejected refund request");
            }
            throw new DownstreamServiceException("Payment Service returned client error " + ex.getStatusCode(), ex);
        } catch (HttpServerErrorException ex) {
            throw new DownstreamServiceException("Payment Service server error " + ex.getStatusCode(), ex);
        } catch (ResourceAccessException ex) {
            throw new DownstreamServiceException("Payment Service unreachable or timed out during refund request", ex);
        } catch (RestClientException ex) {
            throw new DownstreamServiceException("Failed invoking Payment Service refund endpoint", ex);
        }
    }

    private void applyServiceHeaders(
            HttpHeaders headers,
            String httpMethod,
            String canonicalPath,
            String correlationId
    ) {
        headers.set(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, serviceName);
        headers.set(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH,
                serviceAssertionService.sign(serviceName, httpMethod, canonicalPath));
        if (correlationId != null && !correlationId.isBlank()) {
            headers.set(SecurityHeaders.HEADER_CORRELATION_ID, correlationId);
        }
    }

    private String extractErrorCode(HttpClientErrorException ex) {
        return extractJsonText(ex.getResponseBodyAsString(), "errorCode");
    }

    private String extractErrorMessage(HttpClientErrorException ex, String fallback) {
        String msg = extractJsonText(ex.getResponseBodyAsString(), "message");
        return (msg != null && !msg.isBlank()) ? msg : fallback;
    }

    private String extractJsonText(String body, String field) {
        if (body == null || body.isBlank()) {
            return null;
        }
        try {
            JsonNode root = ERROR_BODY_MAPPER.readTree(body);
            String val = root.path(field).asText(null);
            return (val != null && !val.isBlank()) ? val.trim() : null;
        } catch (Exception ignored) {
            return null;
        }
    }

    public enum RefundTriggerOutcome {
        SUCCEEDED,
        QUEUED_OR_IN_PROGRESS,
        NOT_FOUND,
        NO_PAYMENT,
        NOT_REFUNDABLE,
        FAILED_REQUIRES_MANUAL_RETRY
    }

    public record RefundTriggerResult(
            RefundTriggerOutcome outcome,
            String remoteRefundStatus,
            String detail
    ) {
    }

    private record TriggerRefundPayload(String reason, boolean retryIfFailed) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private record PaymentSummaryPayload(PaymentView payment) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private record PaymentView(String status, RefundView refund) {
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    private record RefundView(String status, String lastError) {
    }
}
