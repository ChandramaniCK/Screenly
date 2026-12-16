package com.screenly.inventory.repository;

import com.screenly.inventory.entity.OutboxEvent;
import com.screenly.inventory.entity.OutboxStatus;
import com.screenly.inventory.entity.ProcessedEvent;
import com.screenly.inventory.entity.ReservationStatus;
import com.screenly.inventory.entity.SeatReservation;
import com.screenly.inventory.entity.SeatStatus;
import com.screenly.inventory.entity.ShowInventory;
import com.screenly.inventory.entity.ShowInventoryStatus;
import com.screenly.inventory.entity.ShowSeat;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.data.domain.PageRequest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.context.ActiveProfiles;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
@ActiveProfiles("test")
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
class InventoryRepositoryFlywayTest {

    @Autowired
    private ShowInventoryRepository showInventoryRepository;

    @Autowired
    private ShowSeatRepository showSeatRepository;

    @Autowired
    private SeatReservationRepository seatReservationRepository;

    @Autowired
    private SeatReservationItemRepository reservationItemRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private EntityManager entityManager;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void persistsShowInventorySeatsReservationAndItemsWithAuditFields() {
        ShowInventory show = createShowInventory(UUID.randomUUID(), 2);
        ShowSeat a1 = showSeatRepository.saveAndFlush(buildSeat(show, "A1", "A", 1, "REGULAR", "250.00"));
        ShowSeat a2 = showSeatRepository.saveAndFlush(buildSeat(show, "A2", "A", 2, "REGULAR", "250.00"));

        UUID bookingId = UUID.randomUUID();
        Instant expiresAt = Instant.now().plus(5, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.MILLIS);
        SeatReservation reservation = SeatReservation.builder()
                .bookingId(bookingId)
                .show(show)
                .idempotencyKey("reserve-" + bookingId)
                .requestHash("hash-1")
                .status(ReservationStatus.RESERVED)
                .seatCount(2)
                .expiresAt(expiresAt)
                .build();
        reservation.addItem(a1);
        reservation.addItem(a2);
        SeatReservation savedReservation = seatReservationRepository.saveAndFlush(reservation);

        a1.setStatus(SeatStatus.LOCKED);
        a1.setActiveReservation(savedReservation);
        a1.setLockedByBookingId(bookingId);
        a1.setLockExpiresAt(expiresAt);
        a2.setStatus(SeatStatus.LOCKED);
        a2.setActiveReservation(savedReservation);
        a2.setLockedByBookingId(bookingId);
        a2.setLockExpiresAt(expiresAt);
        showSeatRepository.saveAllAndFlush(List.of(a1, a2));
        entityManager.clear();

        SeatReservation loaded = seatReservationRepository.findWithItemsByBookingId(bookingId).orElseThrow();
        assertThat(loaded.getVersion()).isNotNull();
        assertThat(loaded.getCreatedAt()).isNotNull();
        assertThat(loaded.getUpdatedAt()).isNotNull();
        assertThat(loaded.getItems()).extracting("seatNumber").containsExactly("A1", "A2");
        assertThat(showSeatRepository.countByShowShowIdAndStatus(show.getShowId(), SeatStatus.LOCKED)).isEqualTo(2);
        assertThat(showSeatRepository.findAllByActiveReservationId(savedReservation.getId())).hasSize(2);
        assertThat(reservationItemRepository.findAllByReservationIdOrderBySeatNumberAsc(savedReservation.getId())).hasSize(2);
    }

    @Test
    void enforcesUniqueSeatPerShowAndAllowsSharedGridCoordinatesAndCrossShowReuse() {
        ShowInventory showA = createShowInventory(UUID.randomUUID(), 3);
        ShowInventory showB = createShowInventory(UUID.randomUUID(), 2);

        showSeatRepository.saveAndFlush(buildSeat(showA, "A1", "A", 1, "REGULAR", "250.00"));
        showSeatRepository.saveAndFlush(buildSeat(showA, "A1-WC", "A", 1, "ACCESSIBLE", "250.00"));
        ShowSeat showBSeat = showSeatRepository.saveAndFlush(buildSeat(showB, "A1", "A", 1, "VIP", "500.00"));
        assertThat(showBSeat.getId()).isNotNull();
        assertThat(showSeatRepository.findAllByShowShowIdOrderByRowLabelAscColumnNumberAsc(showA.getShowId())).hasSize(2);

        ShowSeat duplicateSeatNumber = buildSeat(showA, "A1", "B", 1, "REGULAR", "250.00");
        assertThatThrownBy(() -> showSeatRepository.saveAndFlush(duplicateSeatNumber))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void enforcesShowScopedIdempotencyAllowsMultipleNullAsyncKeysAndRejectsDeleteOfReferencedHold() {
        ShowInventory showA = createShowInventory(UUID.randomUUID(), 3);
        ShowInventory showB = createShowInventory(UUID.randomUUID(), 2);
        ShowSeat seatA1 = showSeatRepository.saveAndFlush(buildSeat(showA, "B1", "B", 1, "PREMIUM", "350.00"));

        UUID booking1 = UUID.randomUUID();
        Instant expiresAt = Instant.now().plus(5, ChronoUnit.MINUTES);
        SeatReservation res1 = SeatReservation.builder()
                .bookingId(booking1)
                .show(showA)
                .idempotencyKey("shared-idem-key")
                .status(ReservationStatus.RESERVED)
                .seatCount(1)
                .expiresAt(expiresAt)
                .build();
        res1.addItem(seatA1);
        SeatReservation savedRes1 = seatReservationRepository.saveAndFlush(res1);

        seatA1.setStatus(SeatStatus.LOCKED);
        seatA1.setActiveReservation(savedRes1);
        seatA1.setLockedByBookingId(booking1);
        seatA1.setLockExpiresAt(expiresAt);
        showSeatRepository.saveAndFlush(seatA1);

        // Same non-null idempotency key on a different show succeeds
        SeatReservation otherShowSameKey = SeatReservation.builder()
                .bookingId(UUID.randomUUID())
                .show(showB)
                .idempotencyKey("shared-idem-key")
                .status(ReservationStatus.RESERVED)
                .seatCount(1)
                .expiresAt(expiresAt)
                .build();
        seatReservationRepository.saveAndFlush(otherShowSameKey);
        assertThat(seatReservationRepository.findByShowShowIdAndIdempotencyKey(showA.getShowId(), "shared-idem-key"))
                .isPresent();

        // Two async reservations on the same show without HTTP Idempotency-Key (null/blank) both succeed
        SeatReservation async1 = SeatReservation.builder()
                .bookingId(UUID.randomUUID())
                .show(showA)
                .idempotencyKey(null)
                .status(ReservationStatus.RESERVED)
                .seatCount(1)
                .expiresAt(expiresAt)
                .build();
        SeatReservation async2 = SeatReservation.builder()
                .bookingId(UUID.randomUUID())
                .show(showA)
                .idempotencyKey("   ")
                .status(ReservationStatus.RESERVED)
                .seatCount(1)
                .expiresAt(expiresAt)
                .build();
        seatReservationRepository.saveAllAndFlush(List.of(async1, async2));

        // Deleting a SeatReservation actively referenced by show_seats.active_reservation_id fails via RESTRICT
        assertThatThrownBy(() -> jdbcTemplate.update("DELETE FROM seat_reservations WHERE id = ?", savedRes1.getId()))
                .isInstanceOf(DataIntegrityViolationException.class);
        entityManager.clear();

        // Duplicate (show_id, idempotency_key) fails on same show
        ShowInventory attachedShowA = showInventoryRepository.getReferenceById(showA.getShowId());
        SeatReservation duplicateShowIdem = SeatReservation.builder()
                .bookingId(UUID.randomUUID())
                .show(attachedShowA)
                .idempotencyKey("shared-idem-key")
                .status(ReservationStatus.RESERVED)
                .seatCount(1)
                .expiresAt(expiresAt)
                .build();
        assertThatThrownBy(() -> seatReservationRepository.saveAndFlush(duplicateShowIdem))
                .isInstanceOf(DataIntegrityViolationException.class);
        entityManager.clear();

        // Duplicate booking_id fails
        SeatReservation duplicateBooking = SeatReservation.builder()
                .bookingId(booking1)
                .show(attachedShowA)
                .idempotencyKey("another-key")
                .status(ReservationStatus.RESERVED)
                .seatCount(1)
                .expiresAt(expiresAt)
                .build();
        assertThatThrownBy(() -> seatReservationRepository.saveAndFlush(duplicateBooking))
                .isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void enforcesDatabaseStateCheckConstraintsIncludingBookedTimestamp() {
        ShowInventory show = createShowInventory(UUID.randomUUID(), 3);
        Instant now = Instant.now();

        assertThatThrownBy(() -> jdbcTemplate.update(
                """
                INSERT INTO show_seats (
                    id, show_id, seat_number, row_label, column_number, seat_tier, price,
                    status, active_reservation_id, locked_by_booking_id, lock_expires_at, version, created_at, updated_at
                ) VALUES (?, ?, 'C1', 'C', 1, 'REGULAR', 200.00, 'LOCKED', NULL, ?, NULL, 0, ?, ?)
                """,
                UUID.randomUUID(), show.getShowId(), UUID.randomUUID(), Timestamp.from(now), Timestamp.from(now)
        )).isInstanceOf(DataIntegrityViolationException.class);

        assertThatThrownBy(() -> jdbcTemplate.update(
                """
                INSERT INTO show_seats (
                    id, show_id, seat_number, row_label, column_number, seat_tier, price,
                    status, locked_by_booking_id, version, created_at, updated_at
                ) VALUES (?, ?, 'C2', 'C', 2, 'REGULAR', 200.00, 'AVAILABLE', ?, 0, ?, ?)
                """,
                UUID.randomUUID(), show.getShowId(), UUID.randomUUID(), Timestamp.from(now), Timestamp.from(now)
        )).isInstanceOf(DataIntegrityViolationException.class);

        assertThatThrownBy(() -> jdbcTemplate.update(
                """
                INSERT INTO show_seats (
                    id, show_id, seat_number, row_label, column_number, seat_tier, price,
                    status, active_reservation_id, locked_by_booking_id, booked_at, version, created_at, updated_at
                ) VALUES (?, ?, 'C3', 'C', 3, 'REGULAR', 200.00, 'BOOKED', ?, ?, NULL, 0, ?, ?)
                """,
                UUID.randomUUID(), show.getShowId(), UUID.randomUUID(), UUID.randomUUID(), Timestamp.from(now), Timestamp.from(now)
        )).isInstanceOf(DataIntegrityViolationException.class);
    }

    @Test
    void supportsOptimisticLockingOutboxAndProcessedEvents() {
        ShowInventory show = createShowInventory(UUID.randomUUID(), 1);
        ShowSeat seat = showSeatRepository.saveAndFlush(buildSeat(show, "D1", "D", 1, "VIP", "600.00"));
        entityManager.clear();

        ShowSeat copy1 = showSeatRepository.findById(seat.getId()).orElseThrow();
        entityManager.detach(copy1);

        ShowSeat copy2 = showSeatRepository.findById(seat.getId()).orElseThrow();
        copy2.setPrice(new BigDecimal("650.00"));
        showSeatRepository.saveAndFlush(copy2);
        entityManager.clear();

        copy1.setPrice(new BigDecimal("700.00"));
        assertThatThrownBy(() -> showSeatRepository.saveAndFlush(copy1))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
        entityManager.clear();

        UUID bookingId = UUID.randomUUID();
        outboxEventRepository.saveAndFlush(OutboxEvent.builder()
                .aggregateType("SEAT_RESERVATION")
                .aggregateId(bookingId.toString())
                .eventType("SeatsReservedEvent")
                .topic("screenly.inventory.seats-reserved")
                .payload("{}")
                .status(OutboxStatus.PENDING)
                .build());
        processedEventRepository.saveAndFlush(ProcessedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("ShowCreatedEvent")
                .bookingId(bookingId)
                .showId(show.getShowId())
                .build());

        assertThat(outboxEventRepository.findByStatusOrderByCreatedAtAsc(OutboxStatus.PENDING, PageRequest.of(0, 10)))
                .hasSize(1);
        assertThat(processedEventRepository.findAllByBookingIdOrderByProcessedAtAsc(bookingId)).hasSize(1);
        assertThat(processedEventRepository.findAllByShowIdOrderByProcessedAtAsc(show.getShowId())).hasSize(1);
    }

    private ShowInventory createShowInventory(UUID showId, int totalSeats) {
        return showInventoryRepository.saveAndFlush(ShowInventory.builder()
                .showId(showId)
                .eventId(UUID.randomUUID())
                .screenId(UUID.randomUUID())
                .showStartTime(Instant.now().plus(1, ChronoUnit.DAYS))
                .totalSeats(totalSeats)
                .status(ShowInventoryStatus.ACTIVE)
                .build());
    }

    private ShowSeat buildSeat(
            ShowInventory show,
            String seatNumber,
            String rowLabel,
            int columnNumber,
            String seatTier,
            String price
    ) {
        return ShowSeat.builder()
                .show(show)
                .seatNumber(seatNumber)
                .rowLabel(rowLabel)
                .columnNumber(columnNumber)
                .seatTier(seatTier)
                .price(new BigDecimal(price))
                .status(SeatStatus.AVAILABLE)
                .build();
    }
}
