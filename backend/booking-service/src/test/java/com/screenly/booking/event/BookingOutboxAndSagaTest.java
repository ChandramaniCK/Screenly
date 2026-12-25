package com.screenly.booking.event;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.screenly.booking.client.InventoryReservationStatus;
import com.screenly.booking.client.PaymentClient;
import com.screenly.booking.client.SeatInventoryClient;
import com.screenly.booking.client.SeatReleaseOutcome;
import com.screenly.booking.client.SeatReservationLookupResult;
import com.screenly.booking.entity.OutboxEvent;
import com.screenly.booking.entity.OutboxStatus;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.entity.RecoveryTaskType;
import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.booking.repository.OutboxEventRepository;
import com.screenly.booking.repository.ProcessedEventRepository;
import com.screenly.booking.service.impl.BookingExpirationScheduler;
import com.screenly.booking.service.impl.BookingRecoveryScheduler;
import com.screenly.booking.service.impl.BookingTransactionService;
import com.screenly.booking.service.impl.PaymentConfirmationExecutor;
import com.screenly.booking.service.impl.SeatReleaseExecutor;
import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.BookingCreatedEvent;
import com.screenly.common.event.payload.SeatsExpiredEvent;
import com.screenly.common.event.payload.SeatsReservationFailedEvent;
import com.screenly.common.event.payload.SeatsReservedEvent;
import com.screenly.common.exception.ConflictException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.common.PartitionInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class BookingOutboxAndSagaTest {

    @Mock
    private OutboxEventRepository outboxEventRepository;
    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;
    @Mock
    private ProcessedEventRepository processedEventRepository;
    @Mock
    private BookingTransactionService transactionService;
    @Mock
    private SeatInventoryClient seatInventoryClient;

    @Mock
    private PaymentClient paymentClient;
    @Mock
    private TransactionTemplate transactionTemplate;

    private MeterRegistry meterRegistry;
    private ObjectProvider<MeterRegistry> registryProvider;
    private ObjectMapper objectMapper;
    private BookingOutboxWriter outboxWriter;
    private BookingOutboxRelay outboxRelay;
    private BookingSagaConsumer sagaConsumer;
    private SeatReleaseExecutor seatReleaseExecutor;
    private PaymentConfirmationExecutor paymentConfirmationExecutor;
    private BookingExpirationScheduler expirationScheduler;
    private BookingRecoveryScheduler recoveryScheduler;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        meterRegistry = new SimpleMeterRegistry();
        registryProvider = mock(ObjectProvider.class);

        outboxWriter = new BookingOutboxWriter(outboxEventRepository, objectMapper);
        outboxRelay = new BookingOutboxRelay(outboxEventRepository, kafkaTemplate, transactionTemplate, registryProvider);
        ReflectionTestUtils.setField(outboxRelay, "batchSize", 25);
        ReflectionTestUtils.setField(outboxRelay, "maxRetries", 5);
        ReflectionTestUtils.setField(outboxRelay, "leaseDurationMs", 90000L);
        ReflectionTestUtils.setField(outboxRelay, "sendTimeoutMs", 3000L);

        seatReleaseExecutor = new SeatReleaseExecutor(transactionService, seatInventoryClient, registryProvider);
        paymentConfirmationExecutor = new PaymentConfirmationExecutor(
                transactionService, seatInventoryClient, seatReleaseExecutor, paymentClient, registryProvider
        );
        sagaConsumer = new BookingSagaConsumer(
                objectMapper,
                processedEventRepository,
                transactionService,
                seatReleaseExecutor,
                paymentConfirmationExecutor,
                transactionTemplate
        );
        expirationScheduler = new BookingExpirationScheduler(transactionService, seatReleaseExecutor);
        recoveryScheduler = new BookingRecoveryScheduler(transactionService, seatReleaseExecutor, paymentConfirmationExecutor);
    }

    @Test
    void outboxRelayShouldSendOutsideClaimTxAndTrackRetriesAndMetrics() {
        when(registryProvider.getIfAvailable()).thenReturn(meterRegistry);
        UUID bookingId = UUID.randomUUID();
        BookingCreatedEvent createdEvent = new BookingCreatedEvent(
                bookingId, "SCR-20261214-0001", UUID.randomUUID(), "u@screenly.dev",
                UUID.randomUUID(), List.of("A1"), new BigDecimal("250.00"), "INR", Instant.now().plusSeconds(300)
        );
        outboxWriter.enqueue("Booking", bookingId.toString(), "BookingCreatedEvent", KafkaTopics.BOOKING_CREATED, "corr-1", createdEvent);
        ArgumentCaptor<OutboxEvent> savedCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(savedCaptor.capture());
        assertThat(savedCaptor.getValue().getStatus()).isEqualTo(OutboxStatus.PENDING);

        OutboxEvent ok = OutboxEvent.builder()
                .id(UUID.randomUUID()).aggregateType("Booking").aggregateId("b1")
                .eventType("BookingCreatedEvent").topic(KafkaTopics.BOOKING_CREATED)
                .payload("{\"eventId\":\"ok\"}").status(OutboxStatus.PENDING).retryCount(0).build();
        OutboxEvent failing = OutboxEvent.builder()
                .id(UUID.randomUUID()).aggregateType("Booking").aggregateId("b2")
                .eventType("BookingCreatedEvent").topic(KafkaTopics.BOOKING_CREATED)
                .payload("{\"eventId\":\"fail\"}").status(OutboxStatus.PENDING).retryCount(4).build();

        AtomicBoolean insideSimulatedTx = new AtomicBoolean(false);
        when(transactionTemplate.execute(any())).thenAnswer(inv -> {
            TransactionCallback<?> cb = inv.getArgument(0);
            insideSimulatedTx.set(true);
            try {
                return cb.doInTransaction(mock(TransactionStatus.class));
            } finally {
                insideSimulatedTx.set(false);
            }
        });
        doAnswer(inv -> {
            Consumer<TransactionStatus> action = inv.getArgument(0);
            insideSimulatedTx.set(true);
            try {
                action.accept(mock(TransactionStatus.class));
            } finally {
                insideSimulatedTx.set(false);
            }
            return null;
        }).when(transactionTemplate).executeWithoutResult(any());

        when(outboxEventRepository.claimPendingBatch(anyInt())).thenReturn(List.of(ok, failing));
        when(outboxEventRepository.markPublishedIfProcessing(eq(ok.getId()), any())).thenReturn(1);
        when(outboxEventRepository.markAttemptFailedIfProcessing(eq(failing.getId()), eq(OutboxStatus.FAILED), eq(5), anyString()))
                .thenReturn(1);

        CompletableFuture<SendResult<String, String>> okFuture = CompletableFuture.completedFuture(mock(SendResult.class));
        CompletableFuture<SendResult<String, String>> failFuture = new CompletableFuture<>();
        failFuture.completeExceptionally(new RuntimeException("Broker unavailable"));

        when(kafkaTemplate.send(KafkaTopics.BOOKING_CREATED, "b1", "{\"eventId\":\"ok\"}"))
                .thenAnswer(inv -> {
                    assertThat(insideSimulatedTx.get()).isFalse();
                    assertThat(TransactionSynchronizationManager.isActualTransactionActive()).isFalse();
                    return okFuture;
                });
        when(kafkaTemplate.send(KafkaTopics.BOOKING_CREATED, "b2", "{\"eventId\":\"fail\"}"))
                .thenReturn(failFuture);

        outboxRelay.publishPendingEvents();

        assertThat(ok.getStatus()).isEqualTo(OutboxStatus.PROCESSING);
        assertThat(ok.getLockedUntil()).isNotNull();
        verify(outboxEventRepository).markPublishedIfProcessing(eq(ok.getId()), any());
        verify(outboxEventRepository).markAttemptFailedIfProcessing(eq(failing.getId()), eq(OutboxStatus.FAILED), eq(5), anyString());

        Counter counter = meterRegistry.find("screenly.booking.outbox.failed").counter();
        assertThat(counter).isNotNull();
        assertThat(counter.count()).isEqualTo(1.0);
    }

    @Test
    void sagaConsumerShouldUseAtomicInsertDeduplicationAndHandlePartitionMismatch() throws Exception {
        doAnswer(inv -> {
            Consumer<TransactionStatus> action = inv.getArgument(0);
            action.accept(mock(TransactionStatus.class));
            return null;
        }).when(transactionTemplate).executeWithoutResult(any());

        UUID bookingId = UUID.randomUUID();
        Instant lockExpires = Instant.now().plusSeconds(300);
        EventEnvelope<SeatsReservedEvent> reservedEnv = EventEnvelope.create(
                "SeatsReservedEvent", "corr-2", "seat-inventory-service",
                new SeatsReservedEvent(bookingId, "SCR-1", UUID.randomUUID(), "u@screenly.dev",
                        UUID.randomUUID(), List.of("A1"), new BigDecimal("250.00"), "INR", lockExpires)
        );
        String reservedJson = objectMapper.writeValueAsString(reservedEnv);

        when(processedEventRepository.insertIfAbsent(eq(reservedEnv.eventId()), eq("SeatsReservedEvent"), eq(bookingId), any()))
                .thenReturn(1)
                .thenReturn(0);
        when(transactionService.markAwaitingPayment(bookingId, lockExpires, "corr-2"))
                .thenReturn(new BookingTransactionService.AwaitingPaymentResult(
                        null, true, com.screenly.booking.entity.BookingStatus.AWAITING_PAYMENT, false));
        sagaConsumer.onSeatsReserved(reservedJson);
        sagaConsumer.onSeatsReserved(reservedJson);

        verify(transactionService).markAwaitingPayment(bookingId, lockExpires, "corr-2");

        // Late SeatsReservedEvent for cancelled booking triggers immediate release after commit
        EventEnvelope<SeatsReservedEvent> lateReservedEnv = EventEnvelope.create(
                "SeatsReservedEvent", "corr-late", "seat-inventory-service",
                new SeatsReservedEvent(bookingId, "SCR-1", UUID.randomUUID(), "u@screenly.dev",
                        UUID.randomUUID(), List.of("A1"), new BigDecimal("250.00"), "INR", lockExpires)
        );
        when(processedEventRepository.insertIfAbsent(eq(lateReservedEnv.eventId()), eq("SeatsReservedEvent"), eq(bookingId), any()))
                .thenReturn(1);
        when(transactionService.markAwaitingPayment(bookingId, lockExpires, "corr-late"))
                .thenReturn(new BookingTransactionService.AwaitingPaymentResult(
                        null, false, com.screenly.booking.entity.BookingStatus.CANCELLED, true));
        sagaConsumer.onSeatsReserved(objectMapper.writeValueAsString(lateReservedEnv));
        verify(transactionService).claimSingleSeatReleaseTask(bookingId, 120000L);

        EventEnvelope<SeatsReservationFailedEvent> failedEnv = EventEnvelope.create(
                "SeatsReservationFailedEvent", "corr-3", "seat-inventory-service",
                new SeatsReservationFailedEvent(bookingId, "SCR-1", UUID.randomUUID(), List.of("A1"), List.of("A1"), "Taken")
        );
        when(processedEventRepository.insertIfAbsent(eq(failedEnv.eventId()), eq("SeatsReservationFailedEvent"), eq(bookingId), any()))
                .thenReturn(1);
        sagaConsumer.onSeatsReservationFailed(objectMapper.writeValueAsString(failedEnv));
        verify(transactionService).markReservationFailed(bookingId, "Taken", false, "corr-3");

        EventEnvelope<SeatsExpiredEvent> expiredEnv = EventEnvelope.create(
                "SeatsExpiredEvent", "corr-4", "seat-inventory-service",
                new SeatsExpiredEvent(bookingId, UUID.randomUUID(), List.of("A1"), Instant.now())
        );
        when(processedEventRepository.insertIfAbsent(eq(expiredEnv.eventId()), eq("SeatsExpiredEvent"), eq(bookingId), any()))
                .thenReturn(1);
        sagaConsumer.onSeatsExpired(objectMapper.writeValueAsString(expiredEnv));
        verify(transactionService).expireIfEligible(bookingId, "corr-4");

        assertThatThrownBy(() -> sagaConsumer.onSeatsReserved("{not-json"))
                .isInstanceOf(IllegalArgumentException.class);

        when(kafkaTemplate.partitionsFor("screenly.inventory.seats-reserved.DLT"))
                .thenReturn(List.of(mock(PartitionInfo.class), mock(PartitionInfo.class), mock(PartitionInfo.class)));
        assertThat(KafkaConsumerConfig.resolveDltPartition(kafkaTemplate, "screenly.inventory.seats-reserved.DLT", 1))
                .isEqualTo(1);
        assertThat(KafkaConsumerConfig.resolveDltPartition(kafkaTemplate, "screenly.inventory.seats-reserved.DLT", 5))
                .isEqualTo(-1);
    }

    @Test
    void expirationAndRecoverySchedulersShouldCoordinateDurableReleaseAndMetrics() {
        when(registryProvider.getIfAvailable()).thenReturn(meterRegistry);

        UUID b1 = UUID.randomUUID();
        UUID b2 = UUID.randomUUID();
        when(transactionService.expireOverdueBatch(50)).thenReturn(List.of(b1, b2));
        expirationScheduler.expireOverdueBookings();
        verify(transactionService).claimSingleSeatReleaseTask(b1, 120000L);
        verify(transactionService).claimSingleSeatReleaseTask(b2, 120000L);

        Instant lease = Instant.now().truncatedTo(ChronoUnit.MILLIS).plusSeconds(120);
        BookingTransactionService.ClaimedRecoveryTask releasedTask = new BookingTransactionService.ClaimedRecoveryTask(
                UUID.randomUUID(), UUID.randomUUID(), RecoveryTaskType.SEAT_RELEASE, "release-1", "Expired", 0, 6, lease);
        BookingTransactionService.ClaimedRecoveryTask absentTask = new BookingTransactionService.ClaimedRecoveryTask(
                UUID.randomUUID(), UUID.randomUUID(), RecoveryTaskType.SEAT_RELEASE, "release-2", "Expired", 0, 6, lease);
        BookingTransactionService.ClaimedRecoveryTask retryTask = new BookingTransactionService.ClaimedRecoveryTask(
                UUID.randomUUID(), UUID.randomUUID(), RecoveryTaskType.SEAT_RELEASE, "release-3", "Cancelled", 1, 6, lease);
        BookingTransactionService.ClaimedRecoveryTask conflictTask = new BookingTransactionService.ClaimedRecoveryTask(
                UUID.randomUUID(), UUID.randomUUID(), RecoveryTaskType.SEAT_RELEASE, "release-4", "Cancelled", 0, 6, lease);

        when(transactionService.claimDueRecoveryTasks(15, 120000L)).thenReturn(
                new BookingTransactionService.RecoveryClaimBatch(
                        List.of(releasedTask, absentTask, retryTask, conflictTask), 1, 2
                )
        );
        when(seatInventoryClient.releaseSeatsWithOutcome(releasedTask.bookingId(), "Expired", "release-1", releasedTask.bookingId().toString()))
                .thenReturn(SeatReleaseOutcome.RELEASED);
        when(seatInventoryClient.releaseSeatsWithOutcome(absentTask.bookingId(), "Expired", "release-2", absentTask.bookingId().toString()))
                .thenReturn(SeatReleaseOutcome.ALREADY_ABSENT);
        doThrow(new DownstreamServiceException("Inventory 503"))
                .when(seatInventoryClient).releaseSeatsWithOutcome(retryTask.bookingId(), "Cancelled", "release-3", retryTask.bookingId().toString());
        doThrow(new ConflictException("SEAT_RESERVATION_CONFIRMED", "Already confirmed"))
                .when(seatInventoryClient).releaseSeatsWithOutcome(conflictTask.bookingId(), "Cancelled", "release-4", conflictTask.bookingId().toString());

        when(transactionService.markRecoverySucceeded(any(), eq(lease))).thenReturn(true);
        when(transactionService.markRecoveryRetryOrExhausted(eq(retryTask), eq(5000L), eq(120000L), anyString()))
                .thenReturn(new BookingTransactionService.RecoveryAttemptOutcome(true, RecoveryTaskStatus.PENDING, 2, Instant.now().plusSeconds(10)));
        when(transactionService.markRecoveryPermanentFailure(eq(conflictTask.id()), eq(lease), eq(0), anyString()))
                .thenReturn(true);

        recoveryScheduler.processDueRecoveryTasks();

        verify(transactionService).markRecoverySucceeded(releasedTask.id(), lease);
        verify(transactionService).markRecoverySucceeded(absentTask.id(), lease);
        verify(transactionService).markRecoveryRetryOrExhausted(eq(retryTask), eq(5000L), eq(120000L), anyString());
        verify(transactionService).markRecoveryPermanentFailure(eq(conflictTask.id()), eq(lease), eq(0), anyString());

        assertThat(meterRegistry.find("screenly.booking.recovery.failed").tag("reason", "LEASE_EXPIRED").counter().count())
                .isEqualTo(1.0);
        assertThat(meterRegistry.find("screenly.booking.recovery.failed").tag("reason", "CONFIRMED_CONFLICT").counter().count())
                .isEqualTo(1.0);
    }

    @Test
    void paymentConfirmationExecutorHandlesTransientRetryAndSplitBrainReconciliationMetrics() {
        when(registryProvider.getIfAvailable()).thenReturn(meterRegistry);
        Instant lease = Instant.now().truncatedTo(ChronoUnit.MILLIS).plusSeconds(120);
        UUID confirmBookingId = UUID.randomUUID();
        UUID reconcileBookingId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();

        BookingTransactionService.ClaimedRecoveryTask confirmTask = new BookingTransactionService.ClaimedRecoveryTask(
                UUID.randomUUID(), confirmBookingId, RecoveryTaskType.PAYMENT_CONFIRM, "pay-confirm-" + confirmBookingId,
                "Confirm", 0, 6, lease, eventId, "PaymentSuccessEvent", "TXN-503"
        );
        doThrow(new DownstreamServiceException("Inventory 503"))
                .when(seatInventoryClient).confirmSeats(confirmBookingId, "TXN-503", "confirm-" + confirmBookingId, confirmBookingId.toString());
        when(transactionService.markRecoveryRetryOrExhausted(eq(confirmTask), eq(5000L), eq(120000L), anyString()))
                .thenReturn(new BookingTransactionService.RecoveryAttemptOutcome(true, RecoveryTaskStatus.PENDING, 1, Instant.now().plusSeconds(5)));

        paymentConfirmationExecutor.executeClaimedConfirmation(confirmTask, confirmBookingId.toString(), false);
        verify(transactionService).markRecoveryRetryOrExhausted(eq(confirmTask), eq(5000L), eq(120000L), anyString());
        assertThat(meterRegistry.find("screenly.booking.payment.confirm_retry").tag("stage", "inventory_http").counter().count())
                .isEqualTo(1.0);

        BookingTransactionService.ClaimedRecoveryTask reconcileTask = new BookingTransactionService.ClaimedRecoveryTask(
                UUID.randomUUID(), reconcileBookingId, RecoveryTaskType.PAYMENT_RECONCILE, "pay-reconcile-" + reconcileBookingId,
                "Reconcile", 0, 6, lease, eventId, "PaymentSuccessEvent", "TXN-SPLIT"
        );
        SeatReservationLookupResult confirmedLookup = new SeatReservationLookupResult(
                reconcileBookingId, UUID.randomUUID(), InventoryReservationStatus.CONFIRMED, List.of("A1"), null);
        when(seatInventoryClient.getReservationStatus(reconcileBookingId, reconcileBookingId.toString()))
                .thenReturn(confirmedLookup);
        when(transactionService.applyPaymentReconcileOutcome(reconcileTask, confirmedLookup, reconcileBookingId.toString()))
                .thenReturn(new BookingTransactionService.PaymentReconcileOutcome(true, false, RecoveryTaskStatus.FAILED));

        paymentConfirmationExecutor.executeClaimedReconciliation(reconcileTask, reconcileBookingId.toString());
        assertThat(meterRegistry.find("screenly.booking.payment.split_brain").tag("reason", "inventory_confirmed_terminal_booking").counter().count())
                .isEqualTo(1.0);

        // Exhausting PAYMENT_CONFIRM schedules durable PAYMENT_RECONCILE
        when(transactionService.markRecoveryRetryOrExhausted(eq(confirmTask), eq(5000L), eq(120000L), anyString()))
                .thenReturn(new BookingTransactionService.RecoveryAttemptOutcome(true, RecoveryTaskStatus.FAILED, 6, Instant.now()));
        paymentConfirmationExecutor.executeClaimedConfirmation(confirmTask, confirmBookingId.toString(), false);
        verify(transactionService).schedulePaymentReconcileAfterConfirmExhausted(eq(confirmTask), anyString());

        // PAYMENT_REFUND executor marks task SUCCEEDED when payment-service queues refund, and FAILED on REFUND_FAILED
        UUID refundBookingId = UUID.randomUUID();
        BookingTransactionService.ClaimedRecoveryTask refundTask = new BookingTransactionService.ClaimedRecoveryTask(
                UUID.randomUUID(), refundBookingId, RecoveryTaskType.PAYMENT_REFUND, "pay-refund-" + refundBookingId,
                "Refund mismatch", 0, 6, lease, eventId, "PaymentSuccessEvent", "TXN-REF-1"
        );
        when(paymentClient.triggerRefund(refundBookingId, "Refund mismatch", refundBookingId.toString()))
                .thenReturn(new PaymentClient.RefundTriggerResult(
                        PaymentClient.RefundTriggerOutcome.QUEUED_OR_IN_PROGRESS, "PENDING", null));
        paymentConfirmationExecutor.executeClaimedPaymentRefund(refundTask, refundBookingId.toString());
        verify(transactionService).markRecoverySucceeded(refundTask.id(), lease);

        when(paymentClient.triggerRefund(refundBookingId, "Refund mismatch", refundBookingId.toString()))
                .thenReturn(new PaymentClient.RefundTriggerResult(
                        PaymentClient.RefundTriggerOutcome.FAILED_REQUIRES_MANUAL_RETRY, "FAILED", "Bank rejected"));
        paymentConfirmationExecutor.executeClaimedPaymentRefund(refundTask, refundBookingId.toString());
        verify(transactionService).markRecoveryPermanentFailure(refundTask.id(), lease, 0, "Bank rejected");
    }
}
