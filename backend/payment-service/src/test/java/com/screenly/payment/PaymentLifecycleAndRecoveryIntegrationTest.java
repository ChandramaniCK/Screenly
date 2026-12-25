package com.screenly.payment;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.BookingCancelledEvent;
import com.screenly.common.event.payload.BookingCreatedEvent;
import com.screenly.common.event.payload.BookingExpiredEvent;
import com.screenly.common.event.payload.SeatsExpiredEvent;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.InternalServiceAssertionService;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.payment.client.PaymentGatewayProvider;
import com.screenly.payment.client.SimulatedPaymentGatewayProvider;
import com.screenly.payment.config.PaymentCallbackSignatureService;
import com.screenly.payment.controller.PaymentCallbackController;
import com.screenly.payment.dto.request.InitiatePaymentRequest;
import com.screenly.payment.dto.request.ProviderCallbackRequest;
import com.screenly.payment.entity.OutboxEvent;
import com.screenly.payment.entity.OutboxStatus;
import com.screenly.payment.entity.Payment;
import com.screenly.payment.entity.PaymentExpectation;
import com.screenly.payment.entity.PaymentExpectationStatus;
import com.screenly.payment.entity.PaymentMethod;
import com.screenly.payment.entity.PaymentStatus;
import com.screenly.payment.entity.Refund;
import com.screenly.payment.entity.RefundStatus;
import com.screenly.payment.event.KafkaTopicConfig;
import com.screenly.payment.event.PaymentOutboxRelay;
import com.screenly.payment.exception.PaymentProviderTransientException;
import com.screenly.payment.repository.OutboxEventRepository;
import com.screenly.payment.repository.PaymentCallbackRepository;
import com.screenly.payment.repository.PaymentExpectationRepository;
import com.screenly.payment.repository.PaymentRepository;
import com.screenly.payment.repository.ProcessedEventRepository;
import com.screenly.payment.repository.RefundRepository;
import com.screenly.payment.service.impl.PaymentReconciliationScheduler;
import com.screenly.payment.service.impl.PaymentRefundScheduler;
import com.screenly.payment.service.impl.PaymentTransactionService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.test.utils.ContainerTestUtils;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class PaymentLifecycleAndRecoveryIntegrationTest {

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
        registry.add("spring.kafka.listener.auto-startup", () -> "true");
        registry.add("screenly.scheduling.enabled", () -> "false");
        registry.add("screenly.payment.callback-secret", () -> "test-pg-payment-callback-secret-min-32-chars!!");
        registry.add("screenly.payment.simulated.allow-test-directives", () -> "true");
        registry.add("screenly.payment.reconcile.stale-processing-ms", () -> "500");
        registry.add("screenly.payment.reconcile.initial-backoff-ms", () -> "100");
        registry.add("screenly.payment.refund.initial-backoff-ms", () -> "50");
        registry.add("screenly.internal-auth.secret", () -> "test-pg-internal-auth-secret-minimum-32-chars!!");
        registry.add("screenly.internal-service-auth.secret", () -> "test-pg-internal-service-secret-min-32-chars!!");
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private org.springframework.transaction.support.TransactionTemplate transactionTemplate;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private KafkaListenerEndpointRegistry kafkaListenerEndpointRegistry;

    @Autowired
    private InternalIdentityAssertionService identityAssertionService;

    @Autowired
    private InternalServiceAssertionService serviceAssertionService;

    @Autowired
    private PaymentCallbackSignatureService callbackSignatureService;

    @Autowired
    private SimulatedPaymentGatewayProvider simulatedProvider;

    @Autowired
    private PaymentTransactionService transactionService;

    @Autowired
    private PaymentOutboxRelay outboxRelay;

    @Autowired
    private PaymentReconciliationScheduler reconciliationScheduler;

    @Autowired
    private PaymentRefundScheduler refundScheduler;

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
    void setup() throws Exception {
        for (MessageListenerContainer container : kafkaListenerEndpointRegistry.getListenerContainers()) {
            ContainerTestUtils.waitForAssignment(container, 3);
        }
        callbackRepository.deleteAll();
        refundRepository.deleteAll();
        paymentRepository.deleteAll();
        expectationRepository.deleteAll();
        outboxEventRepository.deleteAll();
        processedEventRepository.deleteAll();
        simulatedProvider.clearState();
    }

    @Test
    void shouldHandleNormalPaymentSuccessDeclineIdempotencyAndDuplicateEvents() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID booking1 = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        UUID createdEventId = UUID.randomUUID();

        BookingCreatedEvent created1 = new BookingCreatedEvent(
                booking1, "SCR-20261224-PAY1", userId, "p1@screenly.dev", showId,
                List.of("A1", "A2"), new BigDecimal("600.00"), "INR", Instant.now().plusSeconds(300)
        );
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, booking1.toString(),
                new EventEnvelope<>(createdEventId, "BookingCreatedEvent", "corr-1", Instant.now(), "booking-service", created1));
        // Duplicate BookingCreatedEvent with same eventId must be deduplicated cleanly
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, booking1.toString(),
                new EventEnvelope<>(createdEventId, "BookingCreatedEvent", "corr-1", Instant.now(), "booking-service", created1));

        PaymentExpectation expectation1 = awaitPresent(() -> expectationRepository.findById(booking1).orElse(null));
        assertThat(expectation1.getStatus()).isEqualTo(PaymentExpectationStatus.OPEN);
        assertThat(expectation1.getSeatNumberList()).containsExactly("A1", "A2");
        assertThat(expectation1.getExpectedAmount()).isEqualByComparingTo("600.00");

        // 1. Initial successful payment -> 201 + outbox PaymentSuccessEvent
        InitiatePaymentRequest payReq1 = new InitiatePaymentRequest(booking1, PaymentMethod.CARD, null, null, "SUCCESS");
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "p1@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "pay-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(payReq1)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.data.status").value("SUCCEEDED"));

        // 2. Idempotent replay with same key & payload -> 200 OK
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "p1@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "pay-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(payReq1)))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("SUCCEEDED"));

        // 3. Same key with mismatched payload -> 409 IDEMPOTENCY_KEY_REUSED
        InitiatePaymentRequest mismatchReq = new InitiatePaymentRequest(booking1, PaymentMethod.UPI, null, null, null);
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "p1@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "pay-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(mismatchReq)))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("IDEMPOTENCY_KEY_REUSED"));

        // 4. Different key on same booking -> 409 PAYMENT_ALREADY_EXISTS (one logical payment per booking)
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "p1@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "pay-key-different")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(payReq1)))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("PAYMENT_ALREADY_EXISTS"));

        // Publish outbox and assert PaymentSuccessEvent hits Kafka
        outboxRelay.publishPendingEvents();
        JsonNode successMsg = pollKafkaForBooking(KafkaTopics.PAYMENT_SUCCESS, booking1);
        assertThat(successMsg.path("eventType").asText()).isEqualTo("PaymentSuccessEvent");
        assertThat(successMsg.path("payload").path("amount").decimalValue()).isEqualByComparingTo("600.00");

        // 5. Declined payment -> FAILED + PaymentFailedEvent
        UUID booking2 = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, booking2.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-2", "booking-service",
                new BookingCreatedEvent(booking2, "SCR-20261224-PAY2", userId, "p1@screenly.dev", showId,
                        List.of("B1"), new BigDecimal("300.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(booking2).orElse(null));

        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "p1@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "pay-key-2")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(booking2, PaymentMethod.CARD, null, null, "DECLINE"))))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.data.status").value("FAILED"));

        outboxRelay.publishPendingEvents();
        JsonNode failedMsg = pollKafkaForBooking(KafkaTopics.PAYMENT_FAILED, booking2);
        assertThat(failedMsg.path("eventType").asText()).isEqualTo("PaymentFailedEvent");
        assertThat(failedMsg.path("payload").path("failureReason").asText()).contains("declined");
    }

    @Test
    void shouldHandleOutOfOrderCancellationAndExpiryBeforePaymentAndPreserveTerminalState() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        UUID cancelledBooking = UUID.randomUUID();
        UUID expiredBooking = UUID.randomUUID();

        // 1. BookingCancelledEvent arrives BEFORE BookingCreatedEvent
        sendKafkaEnvelope(KafkaTopics.BOOKING_CANCELLED, cancelledBooking.toString(), EventEnvelope.create(
                "BookingCancelledEvent", "corr-cancel-early", "booking-service",
                new BookingCancelledEvent(cancelledBooking, "SCR-20261224-CAN1", userId, "u@screenly.dev",
                        showId, List.of("C1"), "User cancelled before payment", Instant.now())
        ));
        PaymentExpectation cancelledExp = awaitPresent(() -> expectationRepository.findById(cancelledBooking).orElse(null));
        assertThat(cancelledExp.getStatus()).isEqualTo(PaymentExpectationStatus.CANCELLED);
        assertThat(paymentRepository.findByBookingId(cancelledBooking)).isEmpty();

        // Late BookingCreatedEvent arrives out-of-order -> metadata backfilled, status remains CANCELLED
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, cancelledBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-create-late", "booking-service",
                new BookingCreatedEvent(cancelledBooking, "SCR-20261224-CAN1", userId, "u@screenly.dev",
                        showId, List.of("C1"), new BigDecimal("400.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitCondition(() -> expectationRepository.findById(cancelledBooking)
                .map(e -> e.getExpectedAmount() != null).orElse(false));
        assertThat(expectationRepository.findById(cancelledBooking).orElseThrow().getStatus())
                .isEqualTo(PaymentExpectationStatus.CANCELLED);

        // Payment initiation rejected cleanly with 409 BOOKING_CANCELLED
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "u@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "pay-cancelled")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(cancelledBooking, PaymentMethod.CARD, null, null, null))))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("BOOKING_CANCELLED"));

        // 2. SeatsExpiredEvent followed by BookingExpiredEvent & BookingCreatedEvent -> remains EXPIRED
        sendKafkaEnvelope(KafkaTopics.SEATS_EXPIRED, expiredBooking.toString(), EventEnvelope.create(
                "SeatsExpiredEvent", "corr-seats-exp", "seat-inventory-service",
                new SeatsExpiredEvent(expiredBooking, showId, List.of("D1"), Instant.now())
        ));
        awaitPresent(() -> expectationRepository.findById(expiredBooking).orElse(null));
        sendKafkaEnvelope(KafkaTopics.BOOKING_EXPIRED, expiredBooking.toString(), EventEnvelope.create(
                "BookingExpiredEvent", "corr-exp", "booking-service",
                new BookingExpiredEvent(expiredBooking, "SCR-20261224-EXP1", userId, "u@screenly.dev", showId, Instant.now())
        ));
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, expiredBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-create-late-2", "booking-service",
                new BookingCreatedEvent(expiredBooking, "SCR-20261224-EXP1", userId, "u@screenly.dev",
                        showId, List.of("D1"), new BigDecimal("450.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitCondition(() -> expectationRepository.findById(expiredBooking)
                .map(e -> e.getExpectedAmount() != null).orElse(false));
        assertThat(expectationRepository.findById(expiredBooking).orElseThrow().getStatus())
                .isEqualTo(PaymentExpectationStatus.EXPIRED);
    }

    @Test
    void shouldAutoRefundWhenCancelledOrExpiredDuringOrAfterPaymentWithoutOverwritingSuccess() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        // Case A: Cancellation arrives AFTER payment SUCCEEDED (and duplicate cancellation must not double refund)
        UUID bookingPaidThenCancelled = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, bookingPaidThenCancelled.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-a", "booking-service",
                new BookingCreatedEvent(bookingPaidThenCancelled, "SCR-20261224-REF1", userId, "r@screenly.dev",
                        showId, List.of("E1"), new BigDecimal("550.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(bookingPaidThenCancelled).orElse(null));

        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "r@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "refund-a-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingPaidThenCancelled, PaymentMethod.UPI, null, null, "SUCCESS"))))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.data.status").value("SUCCEEDED"));

        sendKafkaEnvelope(KafkaTopics.BOOKING_CANCELLED, bookingPaidThenCancelled.toString(), EventEnvelope.create(
                "BookingCancelledEvent", "corr-cancel-after", "booking-service",
                new BookingCancelledEvent(bookingPaidThenCancelled, "SCR-20261224-REF1", userId, "r@screenly.dev",
                        showId, List.of("E1"), "Late cancel", Instant.now())
        ));
        // Second distinct cancellation event must still leave only 1 refund
        sendKafkaEnvelope(KafkaTopics.BOOKING_EXPIRED, bookingPaidThenCancelled.toString(), EventEnvelope.create(
                "BookingExpiredEvent", "corr-exp-after", "booking-service",
                new BookingExpiredEvent(bookingPaidThenCancelled, "SCR-20261224-REF1", userId, "r@screenly.dev",
                        showId, Instant.now())
        ));

        Refund refundA = awaitConditionValue(() -> refundRepository.findByBookingId(bookingPaidThenCancelled)
                .filter(r -> r.getStatus() == RefundStatus.SUCCEEDED).orElse(null));
        assertThat(refundA.getAmount()).isEqualByComparingTo("550.00");
        assertThat(refundA.getRefundReference()).startsWith("REF-");
        // Payment remains SUCCEEDED forever
        assertThat(paymentRepository.findByBookingId(bookingPaidThenCancelled).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.SUCCEEDED);

        outboxRelay.publishPendingEvents();
        JsonNode refundedEvent = pollKafkaForBooking(KafkaTopicConfig.PAYMENT_REFUNDED_TOPIC, bookingPaidThenCancelled);
        assertThat(refundedEvent.path("eventType").asText()).isEqualTo("PaymentRefundedEvent");

        // Case B: Payment is PROCESSING (async), booking expires while processing, late callback confirms SUCCEEDED -> auto-refund!
        UUID bookingAsyncExpired = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, bookingAsyncExpired.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-b", "booking-service",
                new BookingCreatedEvent(bookingAsyncExpired, "SCR-20261224-REF2", userId, "r@screenly.dev",
                        showId, List.of("F1"), new BigDecimal("820.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(bookingAsyncExpired).orElse(null));

        String asyncResp = mockMvc.perform(withUserAuth(post("/api/payments"), userId, "r@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "refund-b-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(bookingAsyncExpired, PaymentMethod.CARD, null, null, "ASYNC_PENDING"))))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.data.status").value("PROCESSING"))
                .andReturn().getResponse().getContentAsString();
        String providerPayId = objectMapper.readTree(asyncResp).path("data").path("providerPaymentId").asText();

        // Booking expires while payment is PROCESSING
        sendKafkaEnvelope(KafkaTopics.BOOKING_EXPIRED, bookingAsyncExpired.toString(), EventEnvelope.create(
                "BookingExpiredEvent", "corr-b-exp", "booking-service",
                new BookingExpiredEvent(bookingAsyncExpired, "SCR-20261224-REF2", userId, "r@screenly.dev",
                        showId, Instant.now())
        ));
        awaitCondition(() -> expectationRepository.findById(bookingAsyncExpired)
                .map(e -> e.getStatus() == PaymentExpectationStatus.EXPIRED).orElse(false));

        // Signed callback delivers SUCCEEDED after expiry -> payment saved as SUCCEEDED + automatic Refund SUCCEEDED!
        ProviderCallbackRequest cbSuccess = new ProviderCallbackRequest(
                "cb-late-success-1", providerPayId, bookingAsyncExpired, "SUCCEEDED", "TXN-LATE-B",
                new BigDecimal("820.00"), "INR", null, Instant.now()
        );
        sendSignedCallback(cbSuccess)
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.data.refund.status").value("SUCCEEDED"));

        // Duplicate callback with same callbackId is ignored, and late FAILED callback cannot overwrite SUCCEEDED!
        sendSignedCallback(cbSuccess).andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("SUCCEEDED"));
        ProviderCallbackRequest lateFailCb = new ProviderCallbackRequest(
                "cb-late-fail-after-success", providerPayId, bookingAsyncExpired, "FAILED", null,
                new BigDecimal("820.00"), "INR", "Late reversal noise", Instant.now()
        );
        sendSignedCallback(lateFailCb).andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("SUCCEEDED"));
    }

    @Test
    void shouldRecoverProviderTimeoutsCrashesRefundRetriesAndExpiredLeases() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        // 1. Provider TIMEOUT -> 202 PROCESSING, no PaymentFailedEvent emitted; override verify -> SUCCEEDED -> PaymentSuccessEvent
        UUID timeoutBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, timeoutBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-to", "booking-service",
                new BookingCreatedEvent(timeoutBooking, "SCR-20261224-TO1", userId, "t@screenly.dev",
                        showId, List.of("G1"), new BigDecimal("500.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(timeoutBooking).orElse(null));

        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "t@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "timeout-key-1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(timeoutBooking, PaymentMethod.NET_BANKING, null, null, "TIMEOUT"))))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.data.status").value("PROCESSING"));

        Payment timeoutPayment = paymentRepository.findByBookingId(timeoutBooking).orElseThrow();
        assertThat(outboxEventRepository.findAll()).isEmpty();

        // Simulate provider actually completed the charge before timeout; run reconciliation scheduler
        simulatedProvider.overrideVerifyOutcome(
                timeoutPayment.getProviderRequestKey(),
                new PaymentGatewayProvider.ProviderStatusResult(
                        PaymentGatewayProvider.VerifyOutcome.SUCCEEDED,
                        "sim-pay-recovered-1",
                        "TXN-RECOVERED-1",
                        new BigDecimal("500.00"),
                        "INR",
                        null
                )
        );
        jdbcTemplate.update("UPDATE payments SET next_reconcile_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(5)), timeoutPayment.getId());
        reconciliationScheduler.reconcileStalePayments();

        Payment reconciled = paymentRepository.findById(timeoutPayment.getId()).orElseThrow();
        assertThat(reconciled.getStatus()).isEqualTo(PaymentStatus.SUCCEEDED);
        assertThat(reconciled.getTransactionReference()).isEqualTo("TXN-RECOVERED-1");

        // 2. Crash between TX1 (INITIATED) and provider call (NOT_FOUND at provider) -> reconciles to FAILED + PaymentFailedEvent
        UUID crashBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, crashBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-crash", "booking-service",
                new BookingCreatedEvent(crashBooking, "SCR-20261224-CR1", userId, "t@screenly.dev",
                        showId, List.of("G2"), new BigDecimal("250.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(crashBooking).orElse(null));

        PaymentTransactionService.BeginPaymentResult crashedBegin = transactionService.beginPaymentInitiation(
                crashBooking, userId, false, "crash-key", "hash-crash",
                PaymentMethod.CARD, null, null, simulatedProvider.providerName()
        );
        jdbcTemplate.update("UPDATE payments SET created_at = ?, next_reconcile_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(10)),
                Timestamp.from(Instant.now().minusSeconds(5)),
                crashedBegin.paymentId());
        reconciliationScheduler.reconcileStalePayments();

        Payment crashedPayment = paymentRepository.findById(crashedBegin.paymentId()).orElseThrow();
        assertThat(crashedPayment.getStatus()).isEqualTo(PaymentStatus.FAILED);

        // 3. Durable Refund retry on transient failures + expired lease recovery + terminal failure after max retries
        UUID retryRefundBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, retryRefundBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-ref-retry", "booking-service",
                new BookingCreatedEvent(retryRefundBooking, "SCR-20261224-RR1", userId, "t@screenly.dev",
                        showId, List.of("H1"), new BigDecimal("700.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(retryRefundBooking).orElse(null));

        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "t@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "ref-retry-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(retryRefundBooking, PaymentMethod.CARD, null, null, "SUCCESS"))))
                .andExpect(status().isCreated());
        Payment paidForRetry = paymentRepository.findByBookingId(retryRefundBooking).orElseThrow();
        String refundIdempotencyKey = "refund-" + paidForRetry.getId();

        // Fail refund once transiently, then succeed on scheduler retry
        simulatedProvider.enqueueRefundScriptStep(refundIdempotencyKey,
                new PaymentProviderTransientException("Gateway 503 during refund"));
        transactionService.triggerInternalRefund(retryRefundBooking, "Retry test");
        refundScheduler.processDueRefunds();

        Refund retriedRefund = refundRepository.findByBookingId(retryRefundBooking).orElseThrow();
        assertThat(retriedRefund.getStatus()).isEqualTo(RefundStatus.PENDING);
        assertThat(retriedRefund.getRetryCount()).isEqualTo(1);

        // Also test expired PROCESSING lease recovery: force PROCESSING with expired locked_until
        jdbcTemplate.update(
                "UPDATE refunds SET status = 'PROCESSING', locked_until = ?, next_attempt_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(10)),
                Timestamp.from(Instant.now().minusSeconds(10)),
                retriedRefund.getId()
        );
        refundScheduler.processDueRefunds();
        Refund completedRefund = refundRepository.findById(retriedRefund.getId()).orElseThrow();
        assertThat(completedRefund.getStatus()).isEqualTo(RefundStatus.SUCCEEDED);

        // 4. Permanent refund rejection -> explicit terminal FAILED
        UUID permFailRefundBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, permFailRefundBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-ref-perm", "booking-service",
                new BookingCreatedEvent(permFailRefundBooking, "SCR-20261224-RP1", userId, "t@screenly.dev",
                        showId, List.of("H2"), new BigDecimal("710.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(permFailRefundBooking).orElse(null));
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "t@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "ref-perm-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(permFailRefundBooking, PaymentMethod.CARD, null, null, "SUCCESS"))))
                .andExpect(status().isCreated());
        Payment paidForPermFail = paymentRepository.findByBookingId(permFailRefundBooking).orElseThrow();
        simulatedProvider.enqueueRefundScriptStep("refund-" + paidForPermFail.getId(),
                new PaymentGatewayProvider.ProviderRefundResult(
                        PaymentGatewayProvider.RefundOutcome.FAILED,
                        "sim-ref-perm", null, null, null, "Account closed"
                ));
        transactionService.triggerInternalRefund(permFailRefundBooking, "Permanent failure test");
        refundScheduler.processDueRefunds();

        Refund failedRefund = refundRepository.findByBookingId(permFailRefundBooking).orElseThrow();
        assertThat(failedRefund.getStatus()).isEqualTo(RefundStatus.FAILED);
        assertThat(failedRefund.getLastError()).contains("Account closed");

        // 4b. Refund transient retry exhaustion -> max_retries reached -> explicit terminal FAILED
        UUID transientExhaustBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, transientExhaustBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-ref-exhaust", "booking-service",
                new BookingCreatedEvent(transientExhaustBooking, "SCR-20261224-RE1", userId, "t@screenly.dev",
                        showId, List.of("H3"), new BigDecimal("720.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(transientExhaustBooking).orElse(null));
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "t@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "ref-exhaust-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(transientExhaustBooking, PaymentMethod.CARD, null, null, "SUCCESS"))))
                .andExpect(status().isCreated());
        Payment paidForExhaust = paymentRepository.findByBookingId(transientExhaustBooking).orElseThrow();
        String exhaustRefundKey = "refund-" + paidForExhaust.getId();
        simulatedProvider.enqueueRefundScriptStep(exhaustRefundKey, new PaymentProviderTransientException("503 #1"));
        simulatedProvider.enqueueRefundScriptStep(exhaustRefundKey, new PaymentProviderTransientException("503 #2"));
        transactionService.triggerInternalRefund(transientExhaustBooking, "Retry exhaustion test");
        Refund initialExhaustRefund = refundRepository.findByBookingId(transientExhaustBooking).orElseThrow();
        jdbcTemplate.update("UPDATE refunds SET max_retries = 2, next_attempt_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(5)), initialExhaustRefund.getId());
        refundScheduler.processDueRefunds();
        assertThat(refundRepository.findById(initialExhaustRefund.getId()).orElseThrow().getStatus())
                .isEqualTo(RefundStatus.PENDING);
        jdbcTemplate.update("UPDATE refunds SET next_attempt_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(5)), initialExhaustRefund.getId());
        refundScheduler.processDueRefunds();
        Refund exhaustedRefund = refundRepository.findById(initialExhaustRefund.getId()).orElseThrow();
        assertThat(exhaustedRefund.getStatus()).isEqualTo(RefundStatus.FAILED);
        assertThat(exhaustedRefund.getRetryCount()).isEqualTo(2);

        // 4c. Payment reconciliation retry/lease exhaustion -> FAILED + PaymentFailedEvent emitted
        UUID reconcileExhaustBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, reconcileExhaustBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-rec-exhaust", "booking-service",
                new BookingCreatedEvent(reconcileExhaustBooking, "SCR-20261224-PE1", userId, "t@screenly.dev",
                        showId, List.of("H4"), new BigDecimal("730.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(reconcileExhaustBooking).orElse(null));
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "t@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "rec-exhaust-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(reconcileExhaustBooking, PaymentMethod.CARD, null, null, "ASYNC_PENDING"))))
                .andExpect(status().isAccepted());
        Payment reconcileExhaustPayment = paymentRepository.findByBookingId(reconcileExhaustBooking).orElseThrow();
        jdbcTemplate.update(
                "UPDATE payments SET max_reconcile_attempts = 2, reconcile_attempts = 1, next_reconcile_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(5)),
                reconcileExhaustPayment.getId()
        );
        reconciliationScheduler.reconcileStalePayments();
        assertThat(paymentRepository.findById(reconcileExhaustPayment.getId()).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.FAILED);
        assertThat(expectationRepository.findById(reconcileExhaustBooking).orElseThrow().getStatus())
                .isEqualTo(PaymentExpectationStatus.FAILED);
        outboxRelay.publishPendingEvents();
        JsonNode exhaustedFailedEvent = pollKafkaForBooking(KafkaTopics.PAYMENT_FAILED, reconcileExhaustBooking);
        assertThat(exhaustedFailedEvent.path("eventType").asText()).isEqualTo("PaymentFailedEvent");

        // 5. Outbox lease expiry + DLT routing on malformed BookingCreatedEvent
        OutboxEvent expiredOutbox = OutboxEvent.builder()
                .aggregateType("Payment")
                .aggregateId(UUID.randomUUID().toString())
                .eventType("PaymentSuccessEvent")
                .topic(KafkaTopics.PAYMENT_SUCCESS)
                .payload("{\"dummy\":true}")
                .status(OutboxStatus.PROCESSING)
                .retryCount(4)
                .lockedUntil(Instant.now().minusSeconds(10))
                .build();
        outboxEventRepository.saveAndFlush(expiredOutbox);
        outboxRelay.claimNextBatch();
        assertThat(outboxEventRepository.findById(expiredOutbox.getId()).orElseThrow().getStatus())
                .isEqualTo(OutboxStatus.FAILED);

        String invalidPayload = "{not-valid-json";
        kafkaTemplate.send(KafkaTopics.BOOKING_CREATED, "bad-key", invalidPayload).get(5, TimeUnit.SECONDS);
        String dltPayload = pollRawKafkaString(KafkaTopics.BOOKING_CREATED + KafkaTopics.DLT_SUFFIX, "bad-key");
        assertThat(dltPayload).isEqualTo(invalidPayload);
    }

    @Test
    void shouldHandleLateSuccessAfterFailedWithoutPublishingSuccessAndRecoverStaleAndFinalRefunds() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        // 1. In-flight INITIATED payment younger than stale-processing-ms must NOT fail prematurely on NOT_FOUND
        UUID inFlightBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, inFlightBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-inflight", "booking-service",
                new BookingCreatedEvent(inFlightBooking, "SCR-20261224-INF1", userId, "l@screenly.dev",
                        showId, List.of("L1"), new BigDecimal("400.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(inFlightBooking).orElse(null));
        PaymentTransactionService.BeginPaymentResult inFlightBegin = transactionService.beginPaymentInitiation(
                inFlightBooking, userId, false, "inflight-key", "hash-inflight",
                PaymentMethod.CARD, null, null, simulatedProvider.providerName()
        );
        jdbcTemplate.update("UPDATE payments SET created_at = ?, next_reconcile_at = ? WHERE id = ?",
                Timestamp.from(Instant.now()), Timestamp.from(Instant.now().minusSeconds(1)), inFlightBegin.paymentId());
        reconciliationScheduler.reconcileStalePayments();
        assertThat(paymentRepository.findById(inFlightBegin.paymentId()).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.PROCESSING);

        // 2. Late SUCCEEDED callback after reconciliation exhaustion (Payment=FAILED, Expectation=FAILED):
        //    never emits PaymentSuccessEvent, preserves audit failure reason, triggers idempotent auto-refund!
        UUID exhaustedBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, exhaustedBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-late-cb", "booking-service",
                new BookingCreatedEvent(exhaustedBooking, "SCR-20261224-LCB1", userId, "l@screenly.dev",
                        showId, List.of("L2"), new BigDecimal("550.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(exhaustedBooking).orElse(null));
        String initResp = mockMvc.perform(withUserAuth(post("/api/payments"), userId, "l@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "late-cb-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(exhaustedBooking, PaymentMethod.CARD, null, null, "ASYNC_PENDING"))))
                .andExpect(status().isAccepted())
                .andReturn().getResponse().getContentAsString();
        String providerPayId = objectMapper.readTree(initResp).path("data").path("providerPaymentId").asText();
        Payment exhaustedPay = paymentRepository.findByBookingId(exhaustedBooking).orElseThrow();
        jdbcTemplate.update(
                "UPDATE payments SET max_reconcile_attempts = 1, reconcile_attempts = 0, next_reconcile_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(5)), exhaustedPay.getId());
        reconciliationScheduler.reconcileStalePayments();
        assertThat(paymentRepository.findById(exhaustedPay.getId()).orElseThrow().getStatus()).isEqualTo(PaymentStatus.FAILED);
        assertThat(expectationRepository.findById(exhaustedBooking).orElseThrow().getStatus())
                .isEqualTo(PaymentExpectationStatus.FAILED);

        sendSignedCallback(new ProviderCallbackRequest(
                "cb-after-exhaust-1", providerPayId, exhaustedBooking, "SUCCEEDED", "TXN-LATE-CB-1",
                new BigDecimal("550.00"), "INR", null, Instant.now()
        ))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.data.refund.status").value("SUCCEEDED"));

        Payment lateCbPaid = paymentRepository.findById(exhaustedPay.getId()).orElseThrow();
        assertThat(lateCbPaid.getFailureReason()).contains("Late provider success after prior failure");
        assertThat(outboxEventRepository.findAll()).noneMatch(e ->
                exhaustedBooking.toString().equals(e.getAggregateId()) && "PaymentSuccessEvent".equals(e.getEventType()));

        // Duplicate late callback with new callbackId must not create a second refund
        sendSignedCallback(new ProviderCallbackRequest(
                "cb-after-exhaust-dup", providerPayId, exhaustedBooking, "SUCCEEDED", "TXN-LATE-CB-1",
                new BigDecimal("550.00"), "INR", null, Instant.now()
        )).andExpect(status().isOk());
        assertThat(refundRepository.findAll().stream().filter(r -> exhaustedBooking.equals(r.getBookingId())).count())
                .isEqualTo(1L);

        // BookingCancelledEvent arriving after FAILED converges expectation FAILED -> CANCELLED
        sendKafkaEnvelope(KafkaTopics.BOOKING_CANCELLED, exhaustedBooking.toString(), EventEnvelope.create(
                "BookingCancelledEvent", "corr-late-cancel", "booking-service",
                new BookingCancelledEvent(exhaustedBooking, "SCR-20261224-LCB1", userId, "l@screenly.dev",
                        showId, List.of("L2"), "Cancelled after PaymentFailedEvent", Instant.now())
        ));
        awaitCondition(() -> expectationRepository.findById(exhaustedBooking)
                .map(e -> e.getStatus() == PaymentExpectationStatus.CANCELLED).orElse(false));

        // 3. Delayed synchronous charge returning SUCCEEDED after Payment was already marked FAILED
        UUID lateSyncBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, lateSyncBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-late-sync", "booking-service",
                new BookingCreatedEvent(lateSyncBooking, "SCR-20261224-LSY1", userId, "l@screenly.dev",
                        showId, List.of("L3"), new BigDecimal("610.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(lateSyncBooking).orElse(null));
        PaymentTransactionService.BeginPaymentResult lateSyncBegin = transactionService.beginPaymentInitiation(
                lateSyncBooking, userId, false, "late-sync-key", "hash-late-sync",
                PaymentMethod.UPI, null, null, simulatedProvider.providerName()
        );
        jdbcTemplate.update("UPDATE payments SET created_at = ?, next_reconcile_at = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(10)),
                Timestamp.from(Instant.now().minusSeconds(5)),
                lateSyncBegin.paymentId());
        reconciliationScheduler.reconcileStalePayments();
        assertThat(paymentRepository.findById(lateSyncBegin.paymentId()).orElseThrow().getStatus())
                .isEqualTo(PaymentStatus.FAILED);

        PaymentTransactionService.PaymentCompletionResult lateSyncResult = transactionService.applyProviderChargeResult(
                lateSyncBegin.paymentId(),
                new PaymentGatewayProvider.ProviderChargeResult(
                        PaymentGatewayProvider.ChargeOutcome.SUCCEEDED,
                        "sim-pay-late-sync", "TXN-LATE-SYNC-1", new BigDecimal("610.00"), "INR", null
                ),
                "corr-late-sync"
        );
        assertThat(lateSyncResult.refundIdToExecute()).isNotNull();
        assertThat(outboxEventRepository.findAll()).noneMatch(e ->
                lateSyncBooking.toString().equals(e.getAggregateId()) && "PaymentSuccessEvent".equals(e.getEventType()));
        refundScheduler.processDueRefunds();
        assertThat(refundRepository.findByBookingId(lateSyncBooking).orElseThrow().getStatus())
                .isEqualTo(RefundStatus.SUCCEEDED);

        // 4. Final-attempt refund crash recovery via verifyRefund (external succeeded before crash!)
        UUID finalCrashBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, finalCrashBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-final-crash", "booking-service",
                new BookingCreatedEvent(finalCrashBooking, "SCR-20261224-FCR1", userId, "l@screenly.dev",
                        showId, List.of("L4"), new BigDecimal("450.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(finalCrashBooking).orElse(null));
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "l@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "final-crash-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(finalCrashBooking, PaymentMethod.CARD, null, null, "SUCCESS"))))
                .andExpect(status().isCreated());
        Payment finalCrashPay = paymentRepository.findByBookingId(finalCrashBooking).orElseThrow();
        String finalRefundKey = "refund-" + finalCrashPay.getId();
        Refund finalCrashRefund = refundRepository.saveAndFlush(Refund.builder()
                .paymentId(finalCrashPay.getId())
                .bookingId(finalCrashBooking)
                .userId(userId)
                .idempotencyKey(finalRefundKey)
                .amount(new BigDecimal("450.00"))
                .currency("INR")
                .status(RefundStatus.PROCESSING)
                .reason("Crash on final attempt")
                .providerName(simulatedProvider.providerName())
                .retryCount(5)
                .maxRetries(6)
                .nextAttemptAt(Instant.now().minusSeconds(10))
                .lockedUntil(Instant.now().minusSeconds(10))
                .build());
        simulatedProvider.registerCompletedRefundDirectly(
                finalRefundKey, "sim-ref-recovered", "REF-FINAL-REC", new BigDecimal("450.00"), "INR");
        refundScheduler.processDueRefunds();
        Refund recoveredFinalRefund = refundRepository.findById(finalCrashRefund.getId()).orElseThrow();
        assertThat(recoveredFinalRefund.getStatus()).isEqualTo(RefundStatus.SUCCEEDED);
        assertThat(recoveredFinalRefund.getRefundReference()).isEqualTo("REF-FINAL-REC");

        // 5. Manual internal /refund against FAILED refund returns 409; retryIfFailed=true recovers safely
        UUID failedRefundBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, failedRefundBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-manual-retry", "booking-service",
                new BookingCreatedEvent(failedRefundBooking, "SCR-20261224-MRE1", userId, "l@screenly.dev",
                        showId, List.of("L5"), new BigDecimal("520.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(failedRefundBooking).orElse(null));
        mockMvc.perform(withUserAuth(post("/api/payments"), userId, "l@screenly.dev", "USER", "POST", "/api/payments")
                        .header("Idempotency-Key", "manual-retry-key")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(
                                new InitiatePaymentRequest(failedRefundBooking, PaymentMethod.CARD, null, null, "SUCCESS"))))
                .andExpect(status().isCreated());
        Payment manualRetryPay = paymentRepository.findByBookingId(failedRefundBooking).orElseThrow();
        refundRepository.saveAndFlush(Refund.builder()
                .paymentId(manualRetryPay.getId())
                .bookingId(failedRefundBooking)
                .userId(userId)
                .idempotencyKey("refund-" + manualRetryPay.getId())
                .amount(new BigDecimal("520.00"))
                .currency("INR")
                .status(RefundStatus.FAILED)
                .reason("Previous failure")
                .providerName(simulatedProvider.providerName())
                .retryCount(2)
                .maxRetries(2)
                .lastError("Temporary gateway rejection")
                .nextAttemptAt(Instant.now())
                .build());
        String refundPath = "/api/payments/internal/bookings/" + failedRefundBooking + "/refund";
        String svcAuth = serviceAssertionService.sign("booking-service", "POST", refundPath);
        mockMvc.perform(post(refundPath)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, svcAuth)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"reason\":\"retry check\",\"retryIfFailed\":false}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("REFUND_FAILED_REQUIRES_RETRY"));

        mockMvc.perform(post(refundPath)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, svcAuth)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"reason\":\"operator retry\",\"retryIfFailed\":true}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.payment.refund.status").value("SUCCEEDED"));

        // 6. Real PostgreSQL outbox lease fencing via OutboxEventRepository: stale Worker 1 cannot overwrite Worker 2
        OutboxEvent fencedEvent = outboxEventRepository.saveAndFlush(OutboxEvent.builder()
                .aggregateType("Payment")
                .aggregateId(UUID.randomUUID().toString())
                .eventType("PaymentSuccessEvent")
                .topic(KafkaTopics.PAYMENT_SUCCESS)
                .payload("{\"fenced\":true}")
                .status(OutboxStatus.PENDING)
                .retryCount(0)
                .build());
        PaymentOutboxRelay.ClaimedOutboxEvent w1Event = outboxRelay.claimNextBatch().stream()
                .filter(e -> fencedEvent.getId().equals(e.id())).findFirst().orElseThrow();
        jdbcTemplate.update("UPDATE outbox_events SET locked_until = ? WHERE id = ?",
                Timestamp.from(Instant.now().minusSeconds(5)), fencedEvent.getId());
        PaymentOutboxRelay.ClaimedOutboxEvent w2Event = outboxRelay.claimNextBatch().stream()
                .filter(e -> fencedEvent.getId().equals(e.id())).findFirst().orElseThrow();
        assertThat(w2Event.lockedUntil()).isNotEqualTo(w1Event.lockedUntil());

        Integer staleFailed = transactionTemplate.execute(status ->
                outboxEventRepository.markAttemptFailedIfProcessing(
                        fencedEvent.getId(), w1Event.lockedUntil(), OutboxStatus.FAILED, 1, "stale worker"));
        Integer stalePublished = transactionTemplate.execute(status ->
                outboxEventRepository.markPublishedIfProcessing(
                        fencedEvent.getId(), w1Event.lockedUntil(), Instant.now().truncatedTo(ChronoUnit.MILLIS)));
        assertThat(staleFailed).isZero();
        assertThat(stalePublished).isZero();

        OutboxEvent stillProcessing = outboxEventRepository.findById(fencedEvent.getId()).orElseThrow();
        assertThat(stillProcessing.getStatus()).isEqualTo(OutboxStatus.PROCESSING);
        assertThat(stillProcessing.getLockedUntil()).isEqualTo(w2Event.lockedUntil());

        Integer ownerPublished = transactionTemplate.execute(status ->
                outboxEventRepository.markPublishedIfProcessing(
                        fencedEvent.getId(), w2Event.lockedUntil(), Instant.now().truncatedTo(ChronoUnit.MILLIS)));
        assertThat(ownerPublished).isEqualTo(1);
    }

    @Test
    void shouldHandleMalformedKafkaRecordRoutingToDltAndConcurrentPaymentVsCancellation() throws Exception {
        // 1. Verify malformed JSON routes to screenly.booking.created.DLT preserving original payload
        String key = "dlt-" + UUID.randomUUID();
        kafkaTemplate.send(KafkaTopics.BOOKING_CREATED, key, "{malformed-json").get(5, TimeUnit.SECONDS);
        String rawDlt = pollRawKafkaString(KafkaTopics.BOOKING_CREATED + KafkaTopics.DLT_SUFFIX, key);
        assertThat(rawDlt).isEqualTo("{malformed-json");

        // 2. Concurrent same Idempotency-Key across 8 threads -> 1 payment created, others replay cleanly
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        UUID concurrentBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, concurrentBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-conc", "booking-service",
                new BookingCreatedEvent(concurrentBooking, "SCR-20261224-CONC", userId, "c@screenly.dev",
                        showId, List.of("J1"), new BigDecimal("999.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(concurrentBooking).orElse(null));

        int threads = 8;
        ExecutorService executor = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        List<Callable<Integer>> tasks = new ArrayList<>();
        String body = objectMapper.writeValueAsString(
                new InitiatePaymentRequest(concurrentBooking, PaymentMethod.CARD, null, null, "SUCCESS"));
        for (int i = 0; i < threads; i++) {
            tasks.add(() -> {
                ready.countDown();
                start.await(5, TimeUnit.SECONDS);
                MvcResult res = mockMvc.perform(withUserAuth(post("/api/payments"), userId, "c@screenly.dev", "USER",
                                "POST", "/api/payments")
                                .header("Idempotency-Key", "shared-concurrent-key")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(body))
                        .andReturn();
                return res.getResponse().getStatus();
            });
        }
        List<Future<Integer>> futures = new ArrayList<>();
        for (Callable<Integer> t : tasks) {
            futures.add(executor.submit(t));
        }
        assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
        start.countDown();
        int createdCount = 0;
        int okCount = 0;
        for (Future<Integer> f : futures) {
            int status = f.get(15, TimeUnit.SECONDS);
            if (status == 201) {
                createdCount++;
            } else if (status == 200) {
                okCount++;
            }
        }
        executor.shutdown();
        assertThat(createdCount).isEqualTo(1);
        assertThat(createdCount + okCount).isEqualTo(threads);
        assertThat(paymentRepository.findByBookingId(concurrentBooking)).isPresent();

        // 3. Concurrent different Idempotency-Keys on same booking + racing cancellation
        UUID raceBooking = UUID.randomUUID();
        sendKafkaEnvelope(KafkaTopics.BOOKING_CREATED, raceBooking.toString(), EventEnvelope.create(
                "BookingCreatedEvent", "corr-race", "booking-service",
                new BookingCreatedEvent(raceBooking, "SCR-20261224-RACE", userId, "c@screenly.dev",
                        showId, List.of("K1"), new BigDecimal("650.00"), "INR", Instant.now().plusSeconds(300))
        ));
        awaitPresent(() -> expectationRepository.findById(raceBooking).orElse(null));

        ExecutorService racePool = Executors.newFixedThreadPool(4);
        CountDownLatch raceReady = new CountDownLatch(4);
        CountDownLatch raceGo = new CountDownLatch(1);
        String raceBody = objectMapper.writeValueAsString(
                new InitiatePaymentRequest(raceBooking, PaymentMethod.UPI, null, null, "SUCCESS"));
        List<Future<Integer>> payFutures = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final int idx = i;
            payFutures.add(racePool.submit(() -> {
                raceReady.countDown();
                raceGo.await(5, TimeUnit.SECONDS);
                return mockMvc.perform(withUserAuth(post("/api/payments"), userId, "c@screenly.dev", "USER",
                                "POST", "/api/payments")
                                .header("Idempotency-Key", "distinct-key-" + idx)
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(raceBody))
                        .andReturn().getResponse().getStatus();
            }));
        }
        Future<?> cancelFuture = racePool.submit(() -> {
            raceReady.countDown();
            raceGo.await(5, TimeUnit.SECONDS);
            transactionService.applyBookingCancelledEvent(
                    UUID.randomUUID(),
                    "BookingCancelledEvent",
                    new BookingCancelledEvent(raceBooking, "SCR-20261224-RACE", userId, "c@screenly.dev",
                            showId, List.of("K1"), "Concurrent cancel", Instant.now()),
                    simulatedProvider.providerName()
            ).ifPresent(id -> refundScheduler.processDueRefunds());
            return null;
        });
        assertThat(raceReady.await(5, TimeUnit.SECONDS)).isTrue();
        raceGo.countDown();
        int paidWinners = 0;
        for (Future<Integer> f : payFutures) {
            int s = f.get(15, TimeUnit.SECONDS);
            if (s == 201) {
                paidWinners++;
            } else {
                assertThat(s).isEqualTo(409);
            }
        }
        cancelFuture.get(15, TimeUnit.SECONDS);
        racePool.shutdown();

        PaymentExpectation finalExp = expectationRepository.findById(raceBooking).orElseThrow();
        assertThat(finalExp.getStatus()).isEqualTo(PaymentExpectationStatus.CANCELLED);
        if (paidWinners == 1) {
            // If payment won before cancel (or finished after cancel), a durable refund MUST exist and succeed!
            refundScheduler.processDueRefunds();
            Refund raceRefund = awaitConditionValue(() -> refundRepository.findByBookingId(raceBooking)
                    .filter(r -> r.getStatus() == RefundStatus.SUCCEEDED).orElse(null));
            assertThat(raceRefund.getAmount()).isEqualByComparingTo("650.00");
        } else {
            assertThat(paymentRepository.findByBookingId(raceBooking)).isEmpty();
        }
    }

    private org.springframework.test.web.servlet.ResultActions sendSignedCallback(ProviderCallbackRequest cb) throws Exception {
        long ts = Instant.now().getEpochSecond();
        String sig = callbackSignatureService.sign(
                cb.callbackId(), cb.providerPaymentId(), cb.bookingId(), cb.status(), cb.amount(), cb.currency(), ts);
        String cbPath = "/api/payments/callbacks/provider";
        String serviceAuth = serviceAssertionService.sign("webhook-relay", "POST", cbPath);
        return mockMvc.perform(post(cbPath)
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, serviceAuth)
                .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "webhook-relay")
                .header(PaymentCallbackController.HEADER_PROVIDER_SIGNATURE, sig)
                .header(PaymentCallbackController.HEADER_PROVIDER_TIMESTAMP, String.valueOf(ts))
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(cb)));
    }

    private void sendKafkaEnvelope(String topic, String key, EventEnvelope<?> envelope) throws Exception {
        kafkaTemplate.send(topic, key, objectMapper.writeValueAsString(envelope)).get(5, TimeUnit.SECONDS);
    }

    private JsonNode pollKafkaForBooking(String topic, UUID bookingId) throws Exception {
        Properties props = consumerProps();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            Instant deadline = Instant.now().plusSeconds(15);
            while (Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> record : records) {
                    if (bookingId.toString().equals(record.key())) {
                        return objectMapper.readTree(record.value());
                    }
                }
            }
        }
        throw new AssertionError("Timed out polling " + topic + " for booking " + bookingId);
    }

    private String pollRawKafkaString(String topic, String key) {
        Properties props = consumerProps();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            Instant deadline = Instant.now().plusSeconds(15);
            while (Instant.now().isBefore(deadline)) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300));
                for (ConsumerRecord<String, String> record : records) {
                    if (key.equals(record.key())) {
                        return record.value();
                    }
                }
            }
        }
        throw new AssertionError("Timed out polling DLT " + topic + " for key " + key);
    }

    private Properties consumerProps() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "pay-it-probe-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        return props;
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

    private <T> T awaitPresent(Supplier<T> supplier) throws InterruptedException {
        return awaitConditionValue(supplier);
    }

    private <T> T awaitConditionValue(Supplier<T> supplier) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(15);
        while (Instant.now().isBefore(deadline)) {
            T val = supplier.get();
            if (val != null) {
                return val;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Condition was not satisfied before timeout");
    }

    private void awaitCondition(Supplier<Boolean> check) throws InterruptedException {
        Instant deadline = Instant.now().plusSeconds(15);
        while (Instant.now().isBefore(deadline)) {
            if (Boolean.TRUE.equals(check.get())) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Boolean condition was not satisfied before timeout");
    }
}
