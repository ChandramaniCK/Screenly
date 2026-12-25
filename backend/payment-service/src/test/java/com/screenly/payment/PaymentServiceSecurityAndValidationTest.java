package com.screenly.payment;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.payload.BookingCreatedEvent;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.InternalServiceAssertionService;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.payment.client.PaymentGatewayProvider;
import com.screenly.payment.client.SimulatedPaymentGatewayProvider;
import com.screenly.payment.config.PaymentCallbackSignatureService;
import com.screenly.payment.controller.PaymentCallbackController;
import com.screenly.payment.dto.request.InitiatePaymentRequest;
import com.screenly.payment.dto.request.ProviderCallbackRequest;
import com.screenly.payment.entity.PaymentMethod;
import com.screenly.payment.entity.PaymentStatus;
import com.screenly.payment.repository.OutboxEventRepository;
import com.screenly.payment.repository.PaymentCallbackRepository;
import com.screenly.payment.repository.PaymentExpectationRepository;
import com.screenly.payment.repository.PaymentRepository;
import com.screenly.payment.repository.ProcessedEventRepository;
import com.screenly.payment.repository.RefundRepository;
import com.screenly.payment.service.impl.PaymentTransactionService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class PaymentServiceSecurityAndValidationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("screenly_payments")
            .withUsername("screenly")
            .withPassword("test_pg_pass");

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"));

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.datasource.driver-class-name", () -> "org.postgresql.Driver");
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.kafka.listener.auto-startup", () -> "false");
        registry.add("screenly.scheduling.enabled", () -> "false");
        registry.add("screenly.payment.callback-secret", () -> "test-pg-payment-callback-secret-min-32-chars!!");
        registry.add("screenly.payment.callback-max-age-seconds", () -> "300");
        registry.add("screenly.payment.simulated.allow-test-directives", () -> "true");
        registry.add("screenly.internal-auth.secret", () -> "test-pg-internal-auth-secret-minimum-32-chars!!");
        registry.add("screenly.internal-service-auth.secret", () -> "test-pg-internal-service-secret-min-32-chars!!");
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private InternalIdentityAssertionService identityAssertionService;

    @Autowired
    private InternalServiceAssertionService serviceAssertionService;

    @Autowired
    private PaymentCallbackSignatureService callbackSignatureService;

    @Autowired
    private PaymentTransactionService transactionService;

    @Autowired
    private SimulatedPaymentGatewayProvider simulatedProvider;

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

    @BeforeEach
    void cleanDb() {
        callbackRepository.deleteAll();
        refundRepository.deleteAll();
        paymentRepository.deleteAll();
        expectationRepository.deleteAll();
        outboxEventRepository.deleteAll();
        processedEventRepository.deleteAll();
        simulatedProvider.clearState();
    }

    @Test
    void shouldRejectMissingOrForgedInternalAssertionsAndMismatchedHeaders() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();

        // Missing X-Internal-Auth even with spoofed X-User-* headers -> 401
        mockMvc.perform(get("/api/payments")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "spoof@screenly.dev"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));

        // Valid signed assertion for userId, but tampered X-User-Id header -> 401 INVALID_INTERNAL_AUTH
        String assertion = identityAssertionService.sign(userId, "USER", "u1@screenly.dev", "GET", "/api/payments");
        mockMvc.perform(get("/api/payments")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, assertion)
                        .header(SecurityHeaders.HEADER_USER_ID, UUID.randomUUID().toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "u1@screenly.dev"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // Valid signed assertion bound to GET /api/payments reused on POST /api/payments -> 401
        mockMvc.perform(post("/api/payments")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, assertion)
                        .header("Idempotency-Key", "k-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingId, PaymentMethod.CARD, null, null, null))))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));
    }

    @Test
    void shouldEnforceOwnershipAndAdminAccessOnPayments() throws Exception {
        UUID ownerId = UUID.randomUUID();
        UUID otherUserId = UUID.randomUUID();
        UUID adminId = UUID.randomUUID();
        UUID bookingId = seedOpenExpectation(ownerId, "owner@screenly.dev", new BigDecimal("500.00"));

        // Other user cannot initiate payment for owner's booking -> 403
        InitiatePaymentRequest req = new InitiatePaymentRequest(bookingId, PaymentMethod.UPI, null, null, null);
        mockMvc.perform(withUserAuth(post("/api/payments"), otherUserId, "other@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "other-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("FORBIDDEN"));

        // Owner initiates payment -> 201
        String responseJson = mockMvc.perform(withUserAuth(post("/api/payments"), ownerId, "owner@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "owner-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.data.status").value("SUCCEEDED"))
                .andReturn().getResponse().getContentAsString();

        UUID paymentId = UUID.fromString(objectMapper.readTree(responseJson).path("data").path("id").asText());

        // Other user cannot fetch owner's payment by paymentId or bookingId -> 403
        mockMvc.perform(withUserAuth(get("/api/payments/" + paymentId), otherUserId, "other@screenly.dev", "USER",
                        "GET", "/api/payments/" + paymentId))
                .andExpect(status().isForbidden());
        mockMvc.perform(withUserAuth(get("/api/payments/booking/" + bookingId), otherUserId, "other@screenly.dev", "USER",
                        "GET", "/api/payments/booking/" + bookingId))
                .andExpect(status().isForbidden());

        // ADMIN can view payment by paymentId and bookingId -> 200
        mockMvc.perform(withUserAuth(get("/api/payments/" + paymentId), adminId, "admin@screenly.dev", "ADMIN",
                        "GET", "/api/payments/" + paymentId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.id").value(paymentId.toString()));
        mockMvc.perform(withUserAuth(get("/api/payments/booking/" + bookingId), adminId, "admin@screenly.dev", "ADMIN",
                        "GET", "/api/payments/booking/" + bookingId))
                .andExpect(status().isOk());
    }

    @Test
    void shouldRestrictInternalAndCallbackEndpointsToInternalServiceAndValidCallbackSignatures() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID bookingId = seedOpenExpectation(userId, "user@screenly.dev", new BigDecimal("700.00"));

        // Unauthenticated internal endpoint -> 401
        mockMvc.perform(get("/api/payments/internal/bookings/" + bookingId))
                .andExpect(status().isUnauthorized());

        // End-user or ADMIN assertion cannot access internal endpoints -> 403 FORBIDDEN
        mockMvc.perform(withUserAuth(get("/api/payments/internal/bookings/" + bookingId),
                        userId, "admin@screenly.dev", "ADMIN", "GET", "/api/payments/internal/bookings/" + bookingId))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("FORBIDDEN"));

        mockMvc.perform(withUserAuth(post("/api/payments/internal/bookings/" + bookingId + "/refund"),
                        userId, "admin@screenly.dev", "ADMIN", "POST", "/api/payments/internal/bookings/" + bookingId + "/refund"))
                .andExpect(status().isForbidden());

        // Valid X-Internal-Service-Auth succeeds on internal summary endpoint
        String serviceAuth = serviceAssertionService.sign(
                "booking-service", "GET", "/api/payments/internal/bookings/" + bookingId);
        mockMvc.perform(get("/api/payments/internal/bookings/" + bookingId)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, serviceAuth)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.expectationStatus").value("OPEN"));

        // Initiate ASYNC_PENDING payment to test callback authentication and HMAC verification
        InitiatePaymentRequest asyncReq = new InitiatePaymentRequest(
                bookingId, PaymentMethod.CARD, null, null, "ASYNC_PENDING");
        String resp = mockMvc.perform(withUserAuth(post("/api/payments"), userId, "user@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "async-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(asyncReq)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.data.status").value("PROCESSING"))
                .andReturn().getResponse().getContentAsString();
        String providerPaymentId = objectMapper.readTree(resp).path("data").path("providerPaymentId").asText();

        ProviderCallbackRequest callback = new ProviderCallbackRequest(
                "cb-1",
                providerPaymentId,
                bookingId,
                "SUCCEEDED",
                "TXN-CB-1",
                new BigDecimal("700.00"),
                "INR",
                null,
                Instant.now()
        );
        String cbPath = "/api/payments/callbacks/provider";
        String cbServiceAuth = serviceAssertionService.sign("webhook-relay", "POST", cbPath);

        // User assertion blocked from callback endpoint -> 403
        mockMvc.perform(withUserAuth(post(cbPath), userId, "admin@screenly.dev", "ADMIN", "POST", cbPath)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(callback)))
                .andExpect(status().isForbidden());

        // Missing provider signature -> 401 INVALID_CALLBACK_SIGNATURE
        mockMvc.perform(post(cbPath)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, cbServiceAuth)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "webhook-relay")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(callback)))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_CALLBACK_SIGNATURE"));

        // Tampered signature -> 401
        long ts = Instant.now().getEpochSecond();
        String sig = callbackSignatureService.sign(
                callback.callbackId(), callback.providerPaymentId(), callback.bookingId(),
                callback.status(), callback.amount(), callback.currency(), ts);
        mockMvc.perform(post(cbPath)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, cbServiceAuth)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "webhook-relay")
                        .header(PaymentCallbackController.HEADER_PROVIDER_SIGNATURE, sig + "tamper")
                        .header(PaymentCallbackController.HEADER_PROVIDER_TIMESTAMP, String.valueOf(ts))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(callback)))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_CALLBACK_SIGNATURE"));

        // Valid service assertion + valid HMAC callback signature -> 200 SUCCEEDED
        mockMvc.perform(post(cbPath)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, cbServiceAuth)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "webhook-relay")
                        .header(PaymentCallbackController.HEADER_PROVIDER_SIGNATURE, sig)
                        .header(PaymentCallbackController.HEADER_PROVIDER_TIMESTAMP, String.valueOf(ts))
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(callback)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.data.transactionReference").value("TXN-CB-1"));

        // Fail-closed check when callback secret is blank or < 32 bytes
        PaymentCallbackSignatureService unconfigured =
                new PaymentCallbackSignatureService("short-secret", 300, Clock.fixed(Instant.now(), ZoneOffset.UTC));
        assertThatThrownBy(() -> unconfigured.verify(sig, String.valueOf(ts), "cb-1",
                providerPaymentId, bookingId, "SUCCEEDED", new BigDecimal("700.00"), "INR"))
                .isInstanceOf(PaymentCallbackSignatureService.InvalidCallbackSignatureException.class);
    }

    @Test
    void shouldValidateRequestParametersPaginationSortingAndProviderProtocol() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID bookingId = seedOpenExpectation(userId, "val@screenly.dev", new BigDecimal("350.00"));

        // Missing Idempotency-Key -> 400
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "val@screenly.dev", "USER", "POST", "/api/payments")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingId, PaymentMethod.CARD, null, null, null))))
                .andExpect(status().isBadRequest());

        // Blank Idempotency-Key -> 400
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "val@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "   ")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingId, PaymentMethod.CARD, null, null, null))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("IDEMPOTENCY_KEY_REQUIRED"));

        // Mismatched supplied amount -> 400 PAYMENT_AMOUNT_MISMATCH
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "val@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "amt-mismatch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingId, PaymentMethod.CARD, new BigDecimal("100.00"), "INR", null))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("PAYMENT_AMOUNT_MISMATCH"));

        // Mismatched supplied currency -> 400 PAYMENT_CURRENCY_MISMATCH
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "val@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "cur-mismatch")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingId, PaymentMethod.CARD, new BigDecimal("350.00"), "USD", null))))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("PAYMENT_CURRENCY_MISMATCH"));

        // Pagination & sorting validation
        mockMvc.perform(withUserAuth(get("/api/payments?page=-1"), userId, "val@screenly.dev", "USER", "GET", "/api/payments"))
                .andExpect(status().isBadRequest());
        mockMvc.perform(withUserAuth(get("/api/payments?size=51"), userId, "val@screenly.dev", "USER", "GET", "/api/payments"))
                .andExpect(status().isBadRequest());
        mockMvc.perform(withUserAuth(get("/api/payments?sortBy=badField"), userId, "val@screenly.dev", "USER", "GET", "/api/payments"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_SORT"));
        mockMvc.perform(withUserAuth(get("/api/payments?sortDir=sideways"), userId, "val@screenly.dev", "USER", "GET", "/api/payments"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_SORT"));
        mockMvc.perform(withUserAuth(get("/api/payments?page=0&size=50&sortBy=amount&sortDir=asc"),
                        userId, "val@screenly.dev", "USER", "GET", "/api/payments"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.size").value(50));

        // Verify valid expectation works with matching amount & currency
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "val@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "valid-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingId, PaymentMethod.WALLET, new BigDecimal("350.00"), "inr", null))))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.data.status").value(PaymentStatus.SUCCEEDED.name()));
        assertThat(paymentRepository.findByBookingId(bookingId)).isPresent();
    }

    private UUID seedOpenExpectation(UUID userId, String email, BigDecimal amount) {
        UUID bookingId = UUID.randomUUID();
        BookingCreatedEvent event = new BookingCreatedEvent(
                bookingId,
                "SCR-20261224-" + bookingId.toString().substring(0, 8).toUpperCase(),
                userId,
                email,
                UUID.randomUUID(),
                List.of("A1", "A2"),
                amount,
                "INR",
                Instant.now().plusSeconds(300)
        );
        transactionService.applyBookingCreatedEvent(UUID.randomUUID(), "BookingCreatedEvent", event);
        return bookingId;
    }

    private MockHttpServletRequestBuilder withUserAuth(
            MockHttpServletRequestBuilder builder,
            UUID userId,
            String email,
            String role,
            String method,
            String path
    ) {
        String assertion = identityAssertionService.sign(userId, role, email, method, path);
        return builder
                .header(SecurityHeaders.HEADER_INTERNAL_AUTH, assertion)
                .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                .header(SecurityHeaders.HEADER_USER_ROLE, role)
                .header(SecurityHeaders.HEADER_USER_EMAIL, email);
    }
}
