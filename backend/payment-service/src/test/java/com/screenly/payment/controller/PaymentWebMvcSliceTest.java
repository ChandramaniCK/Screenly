package com.screenly.payment.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.InternalServiceAssertionService;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.payment.config.GatewayHeaderAuthFilter;
import com.screenly.payment.config.InternalAuthConfig;
import com.screenly.payment.config.InternalServiceAuthConfig;
import com.screenly.payment.config.PaymentCallbackSignatureService;
import com.screenly.payment.config.SecurityConfig;
import com.screenly.payment.dto.request.InitiatePaymentRequest;
import com.screenly.payment.dto.request.ProviderCallbackRequest;
import com.screenly.payment.entity.PaymentMethod;
import com.screenly.payment.exception.GlobalExceptionHandler;
import com.screenly.payment.exception.PaymentProviderProtocolException;
import com.screenly.payment.exception.PaymentProviderTransientException;
import com.screenly.payment.service.PaymentService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = {
        PaymentController.class,
        PaymentCallbackController.class,
        InternalPaymentController.class
})
@Import({
        SecurityConfig.class,
        GatewayHeaderAuthFilter.class,
        InternalAuthConfig.class,
        InternalServiceAuthConfig.class,
        GlobalExceptionHandler.class
})
@ActiveProfiles("test")
class PaymentWebMvcSliceTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private InternalIdentityAssertionService identityAssertionService;

    @Autowired
    private InternalServiceAssertionService serviceAssertionService;

    @MockitoBean
    private PaymentService paymentService;

    @Test
    void shouldMapProviderProtocolAndTransientExceptionsToConsistentHttpErrors() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();
        String userAuth = identityAssertionService.sign(userId, "USER", "slice@screenly.dev", "POST", "/api/payments");

        org.mockito.Mockito.doThrow(new PaymentProviderProtocolException("Missing transaction reference"))
                .when(paymentService).initiatePayment(any(), any(), anyBoolean(), anyString(), anyString());

        mockMvc.perform(post("/api/payments")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, userAuth)
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "slice@screenly.dev")
                        .header("Idempotency-Key", "proto-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingId, PaymentMethod.CARD, null, null, null))))
                .andExpect(status().isBadGateway())
                .andExpect(jsonPath("$.errorCode").value("PAYMENT_PROVIDER_INVALID_RESPONSE"));

        org.mockito.Mockito.doThrow(new PaymentProviderTransientException("Gateway timeout"))
                .when(paymentService).initiatePayment(any(), any(), anyBoolean(), anyString(), anyString());

        mockMvc.perform(post("/api/payments")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, userAuth)
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "slice@screenly.dev")
                        .header("Idempotency-Key", "trans-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingId, PaymentMethod.CARD, null, null, null))))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.errorCode").value("PAYMENT_PROVIDER_UNAVAILABLE"));
    }

    @Test
    void shouldMapCallbackSignatureErrorsValidationAndRoleChecks() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();
        String userAuth = identityAssertionService.sign(userId, "USER", "slice@screenly.dev", "POST", "/api/payments");

        // Null bookingId fails bean validation cleanly with 400
        mockMvc.perform(post("/api/payments")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, userAuth)
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "slice@screenly.dev")
                        .header("Idempotency-Key", "val-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(null, PaymentMethod.UPI, null, null, null))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        // Invalid callback signature exception maps to 401 INVALID_CALLBACK_SIGNATURE
        String cbPath = "/api/payments/callbacks/provider";
        String svcAuth = serviceAssertionService.sign("webhook-relay", "POST", cbPath);
        when(paymentService.handleProviderCallback(any(), any(), any(), anyString()))
                .thenThrow(new PaymentCallbackSignatureService.InvalidCallbackSignatureException("Expired callback timestamp"));

        mockMvc.perform(post(cbPath)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, svcAuth)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "webhook-relay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new ProviderCallbackRequest(
                                "cb-slice-1", "sim-pay-1", bookingId, "SUCCEEDED", "TXN-1",
                                new BigDecimal("250.00"), "INR", null, Instant.now()
                        ))))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_CALLBACK_SIGNATURE"));

        // Actuator health remains permitted without auth while internal path requires ROLE_INTERNAL_SERVICE
        mockMvc.perform(get("/api/payments/internal/bookings/" + bookingId))
                .andExpect(status().isUnauthorized());
    }
}
