package com.screenly.booking.repository;

import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingRecoveryTask;
import com.screenly.booking.entity.BookingSeat;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.entity.OutboxEvent;
import com.screenly.booking.entity.OutboxStatus;
import com.screenly.booking.entity.ProcessedEvent;
import com.screenly.booking.entity.RecoveryTaskStatus;
import com.screenly.booking.entity.RecoveryTaskType;
import com.screenly.booking.entity.ReservationMode;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
@ActiveProfiles("test")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class BookingRepositoryFlywayTest {

    @Autowired
    private BookingRepository bookingRepository;

    @Autowired
    private BookingSeatRepository bookingSeatRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private BookingRecoveryTaskRepository recoveryTaskRepository;

    @Autowired
    private EntityManager entityManager;

    @Test
    void flywayMigrationAndBookingSeatPersistenceShouldWork() {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        Booking booking = buildBooking("SCR-20261214-0001", userId, showId, BookingStatus.PENDING_SEAT_LOCK);
        booking.addSeat(BookingSeat.builder().seatNumber("A1").seatTier("REGULAR").price(new BigDecimal("250.00")).build());
        booking.addSeat(BookingSeat.builder().seatNumber("A2").seatTier("REGULAR").price(new BigDecimal("250.00")).build());

        Booking saved = bookingRepository.saveAndFlush(booking);
        entityManager.clear();

        Booking loaded = bookingRepository.findWithSeatsByIdAndUserId(saved.getId(), userId).orElseThrow();
        assertThat(loaded.getVersion()).isNotNull();
        assertThat(loaded.getSeats()).hasSize(2);
        assertThat(loaded.getTotalAmount()).isEqualByComparingTo("500.00");

        Page<Booking> userPage = bookingRepository.findAllByUserIdOrderByCreatedAtDesc(userId, PageRequest.of(0, 10));
        assertThat(userPage.getTotalElements()).isEqualTo(1);
        assertThat(bookingRepository.findAllByShowIdOrderByCreatedAtDesc(showId)).hasSize(1);
        assertThat(bookingSeatRepository.findAllByBookingIdOrderBySeatNumberAsc(saved.getId())).hasSize(2);
    }

    @Test
    void uniqueConstraintsShouldRejectDuplicateReferenceAndDuplicateSeatPerBooking() {
        UUID userId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        Booking first = buildBooking("SCR-20261214-DUP1", userId, showId, BookingStatus.PENDING_SEAT_LOCK);
        first.addSeat(BookingSeat.builder().seatNumber("B1").seatTier("PREMIUM").price(new BigDecimal("350.00")).build());
        bookingRepository.saveAndFlush(first);

        Booking duplicateRef = buildBooking("SCR-20261214-DUP1", userId, showId, BookingStatus.PENDING_SEAT_LOCK);
        assertThatThrownBy(() -> bookingRepository.saveAndFlush(duplicateRef))
                .isInstanceOf(DataIntegrityViolationException.class);
        entityManager.clear();

        Booking managedFirst = bookingRepository.findWithSeatsById(first.getId()).orElseThrow();
        managedFirst.addSeat(BookingSeat.builder().seatNumber("B1").seatTier("PREMIUM").price(new BigDecimal("350.00")).build());
        assertThatThrownBy(() -> bookingRepository.saveAndFlush(managedFirst))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void optimisticLockingShouldDetectConcurrentBookingUpdates() {
        Booking booking = buildBooking("SCR-20261214-LOCK", UUID.randomUUID(), UUID.randomUUID(), BookingStatus.AWAITING_PAYMENT);
        Booking saved = bookingRepository.saveAndFlush(booking);
        entityManager.clear();

        Booking copy1 = bookingRepository.findById(saved.getId()).orElseThrow();
        entityManager.detach(copy1);

        Booking copy2 = bookingRepository.findById(saved.getId()).orElseThrow();
        copy2.setStatus(BookingStatus.CONFIRMED);
        bookingRepository.saveAndFlush(copy2);
        entityManager.clear();

        copy1.setStatus(BookingStatus.CANCELLED);
        assertThatThrownBy(() -> bookingRepository.saveAndFlush(copy1))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
    }

    @Test
    void outboxAndProcessedEventRepositoriesAndExpiryQueryShouldWork() {
        Booking expired = buildBooking("SCR-20261214-EXP1", UUID.randomUUID(), UUID.randomUUID(), BookingStatus.AWAITING_PAYMENT);
        expired.setExpiresAt(Instant.now().minus(1, ChronoUnit.MINUTES));
        bookingRepository.saveAndFlush(expired);

        List<Booking> overdue = bookingRepository.findAllByStatusInAndExpiresAtBefore(
                List.of(BookingStatus.PENDING_SEAT_LOCK, BookingStatus.AWAITING_PAYMENT),
                Instant.now()
        );
        assertThat(overdue).extracting(Booking::getBookingReference).contains("SCR-20261214-EXP1");

        OutboxEvent outbox = outboxEventRepository.saveAndFlush(OutboxEvent.builder()
                .aggregateType("Booking")
                .aggregateId(expired.getId().toString())
                .eventType("BookingCreatedEvent")
                .topic("screenly.booking.created")
                .payload("{}")
                .status(OutboxStatus.PENDING)
                .retryCount(0)
                .build());

        List<OutboxEvent> pending = outboxEventRepository.findByStatusOrderByCreatedAtAsc(
                OutboxStatus.PENDING, PageRequest.of(0, 10)
        );
        assertThat(pending).extracting(OutboxEvent::getId).contains(outbox.getId());

        UUID eventId = UUID.randomUUID();
        processedEventRepository.saveAndFlush(ProcessedEvent.builder()
                .eventId(eventId)
                .eventType("SeatsReservedEvent")
                .processedAt(Instant.now())
                .build());
        assertThat(processedEventRepository.existsByEventId(eventId)).isTrue();

        // V4: processed_events.booking_id compatibility (null + indexed lookup) and outbox aggregate lookup
        UUID eventWithBookingId = UUID.randomUUID();
        processedEventRepository.saveAndFlush(ProcessedEvent.builder()
                .eventId(eventWithBookingId)
                .eventType("SeatsReservedEvent")
                .bookingId(expired.getId())
                .processedAt(Instant.now().truncatedTo(ChronoUnit.MILLIS))
                .build());
        assertThat(processedEventRepository.findByBookingIdOrderByProcessedAtAsc(expired.getId()))
                .extracting(ProcessedEvent::getEventId)
                .containsExactly(eventWithBookingId);
        assertThat(outboxEventRepository.findTopByAggregateTypeAndAggregateIdAndEventTypeOrderByCreatedAtDesc(
                "Booking", expired.getId().toString(), "BookingCreatedEvent")).isPresent();
    }

    @Test
    void recoveryTaskMappingConstraintsAndRepositoryQueriesShouldWork() {
        Booking booking = bookingRepository.saveAndFlush(buildBooking(
                "SCR-20261214-REC1", UUID.randomUUID(), UUID.randomUUID(), BookingStatus.CANCELLED));
        assertThat(booking.getReservationMode()).isEqualTo(ReservationMode.SYNC_HTTP);

        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Instant lease = now.plusSeconds(60);
        BookingRecoveryTask releaseTask = recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(booking.getId())
                .taskType(RecoveryTaskType.SEAT_RELEASE)
                .idempotencyKey("release-" + booking.getId())
                .reason("User cancelled")
                .status(RecoveryTaskStatus.PENDING)
                .nextAttemptAt(now.minusSeconds(5))
                .build());

        assertThat(releaseTask.getId()).isNotNull();
        assertThat(releaseTask.getRetryCount()).isZero();
        assertThat(releaseTask.getMaxRetries()).isEqualTo(6);
        assertThat(releaseTask.getCreatedAt()).isNotNull();
        assertThat(releaseTask.getUpdatedAt()).isNotNull();

        // Same booking may hold a distinct task type
        BookingRecoveryTask reconcileTask = recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(booking.getId())
                .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                .idempotencyKey("reconcile-" + booking.getId())
                .status(RecoveryTaskStatus.PENDING)
                .nextAttemptAt(now.plusSeconds(120))
                .build());
        assertThat(reconcileTask.getId()).isNotNull();

        // Unique (booking_id, task_type) constraint
        BookingRecoveryTask duplicateType = BookingRecoveryTask.builder()
                .bookingId(booking.getId())
                .taskType(RecoveryTaskType.SEAT_RELEASE)
                .idempotencyKey("release-dup-" + booking.getId())
                .status(RecoveryTaskStatus.PENDING)
                .nextAttemptAt(now)
                .build();
        assertThatThrownBy(() -> recoveryTaskRepository.saveAndFlush(duplicateType))
                .isInstanceOf(DataIntegrityViolationException.class);
        entityManager.clear();

        // Check constraints: retry_count >= 0 and max_retries > 0
        Booking otherBooking = bookingRepository.saveAndFlush(buildBooking(
                "SCR-20261214-REC2", UUID.randomUUID(), UUID.randomUUID(), BookingStatus.FAILED));
        assertThatThrownBy(() -> recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(otherBooking.getId())
                .taskType(RecoveryTaskType.SEAT_RELEASE)
                .idempotencyKey("neg-retry-" + otherBooking.getId())
                .status(RecoveryTaskStatus.PENDING)
                .retryCount(-1)
                .nextAttemptAt(now)
                .build()))
                .isInstanceOf(DataIntegrityViolationException.class);
        entityManager.clear();

        assertThatThrownBy(() -> recoveryTaskRepository.saveAndFlush(BookingRecoveryTask.builder()
                .bookingId(otherBooking.getId())
                .taskType(RecoveryTaskType.STALE_LOCK_RECONCILE)
                .idempotencyKey("zero-max-" + otherBooking.getId())
                .status(RecoveryTaskStatus.PENDING)
                .maxRetries(0)
                .nextAttemptAt(now)
                .build()))
                .isInstanceOf(DataIntegrityViolationException.class);
        entityManager.clear();

        // Query methods and conditional lease-owned updates
        BookingRecoveryTask loaded = recoveryTaskRepository
                .findByBookingIdAndTaskType(booking.getId(), RecoveryTaskType.SEAT_RELEASE)
                .orElseThrow();
        assertThat(recoveryTaskRepository.findByStatusOrderByNextAttemptAtAsc(
                RecoveryTaskStatus.PENDING, PageRequest.of(0, 10))).hasSize(2);
        assertThat(recoveryTaskRepository.findByStatusAndNextAttemptAtLessThanEqualOrderByNextAttemptAtAsc(
                RecoveryTaskStatus.PENDING, now, PageRequest.of(0, 10)).getContent())
                .extracting(BookingRecoveryTask::getId)
                .containsExactly(loaded.getId());

        loaded.setStatus(RecoveryTaskStatus.PROCESSING);
        loaded.setLockedUntil(lease);
        recoveryTaskRepository.saveAndFlush(loaded);

        assertThat(recoveryTaskRepository.markAttemptFailedIfProcessingOwned(
                loaded.getId(), lease.plusSeconds(1), RecoveryTaskStatus.PENDING, 1, now.plusSeconds(10), now, "wrong lease"))
                .isZero();
        assertThat(recoveryTaskRepository.markAttemptFailedIfProcessingOwned(
                loaded.getId(), lease, RecoveryTaskStatus.PENDING, 1, now.plusSeconds(10), now, "transient 503"))
                .isEqualTo(1);

        entityManager.clear();
        BookingRecoveryTask retried = recoveryTaskRepository.findById(loaded.getId()).orElseThrow();
        assertThat(retried.getStatus()).isEqualTo(RecoveryTaskStatus.PENDING);
        assertThat(retried.getRetryCount()).isEqualTo(1);
        assertThat(retried.getLockedUntil()).isNull();
        assertThat(retried.getLastError()).isEqualTo("transient 503");

        retried.setStatus(RecoveryTaskStatus.PROCESSING);
        retried.setLockedUntil(lease);
        recoveryTaskRepository.saveAndFlush(retried);

        assertThat(recoveryTaskRepository.markSucceededIfProcessingOwned(retried.getId(), lease, Instant.now()))
                .isEqualTo(1);
        entityManager.clear();
        BookingRecoveryTask succeeded = recoveryTaskRepository.findById(retried.getId()).orElseThrow();
        assertThat(succeeded.getStatus()).isEqualTo(RecoveryTaskStatus.SUCCEEDED);
        assertThat(succeeded.getLockedUntil()).isNull();
        assertThat(succeeded.getLastError()).isNull();
    }

    private Booking buildBooking(String ref, UUID userId, UUID showId, BookingStatus status) {
        return Booking.builder()
                .bookingReference(ref)
                .userId(userId)
                .userEmail("guest@screenly.dev")
                .showId(showId)
                .eventId(UUID.randomUUID())
                .eventTitle("Horizon of Stars")
                .venueName("Screenly Grand IMAX")
                .screenName("Audi 1")
                .showStartTime(Instant.now().plus(1, ChronoUnit.DAYS))
                .totalAmount(new BigDecimal("500.00"))
                .currency("INR")
                .status(status)
                .expiresAt(Instant.now().plus(5, ChronoUnit.MINUTES))
                .build();
    }
}
