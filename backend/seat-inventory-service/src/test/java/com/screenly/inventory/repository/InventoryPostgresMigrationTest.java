package com.screenly.inventory.repository;

import com.screenly.inventory.entity.ReservationStatus;
import com.screenly.inventory.entity.SeatReservation;
import com.screenly.inventory.entity.SeatStatus;
import com.screenly.inventory.entity.ShowInventory;
import com.screenly.inventory.entity.ShowInventoryStatus;
import com.screenly.inventory.entity.ShowSeat;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.orm.jpa.DataJpaTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DataJpaTest
@Testcontainers
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Transactional(propagation = Propagation.NOT_SUPPORTED)
class InventoryPostgresMigrationTest {

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("screenly_inventory")
            .withUsername("screenly")
            .withPassword("screenly_pg_test");

    @DynamicPropertySource
    static void registerDatasourceProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "validate");
        registry.add("spring.flyway.enabled", () -> "true");
    }

    @Autowired
    private ShowInventoryRepository showInventoryRepository;

    @Autowired
    private ShowSeatRepository showSeatRepository;

    @Autowired
    private SeatReservationRepository seatReservationRepository;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void flywayV1AlignsSeatUniquenessIdempotencyDeleteRestrictAndStateConstraintsOnPostgres16() {
        ShowInventory showA = createShowInventory(UUID.randomUUID(), 3);
        ShowInventory showB = createShowInventory(UUID.randomUUID(), 2);

        // 1. Align with Event Catalog: distinct seatNumbers can share row/col; separate shows reuse seatNumber;
        // duplicate (show_id, seat_number) within the same show is rejected.
        ShowSeat seatShowA = showSeatRepository.saveAndFlush(buildSeat(showA, "A1", "A", 1, "REGULAR", "250.00"));
        ShowSeat accessibleSeatShowA = showSeatRepository.saveAndFlush(buildSeat(showA, "A1-WC", "A", 1, "ACCESSIBLE", "250.00"));
        ShowSeat seatShowB = showSeatRepository.saveAndFlush(buildSeat(showB, "A1", "A", 1, "VIP", "500.00"));
        assertThat(accessibleSeatShowA.getId()).isNotNull();
        assertThat(seatShowB.getId()).isNotNull();

        ShowSeat duplicateSeatA1 = buildSeat(showA, "A1", "B", 1, "REGULAR", "250.00");
        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(s -> showSeatRepository.saveAndFlush(duplicateSeatA1)))
                .isInstanceOf(DataIntegrityViolationException.class);

        // 2. Idempotency scoping: same key allowed across different shows; duplicate within same show rejected;
        // multiple async reservations without HTTP Idempotency-Key (NULL) allowed on same show; booking_id unique.
        Instant expiresAt = Instant.now().plus(5, ChronoUnit.MINUTES).truncatedTo(ChronoUnit.MILLIS);
        UUID bookingA = UUID.randomUUID();
        UUID bookingB = UUID.randomUUID();

        UUID resAId = transactionTemplate.execute(status -> {
            ShowInventory attachedShowA = showInventoryRepository.getReferenceById(showA.getShowId());
            ShowSeat attachedSeatA = showSeatRepository.findById(seatShowA.getId()).orElseThrow();
            SeatReservation resA = SeatReservation.builder()
                    .bookingId(bookingA)
                    .show(attachedShowA)
                    .idempotencyKey("shared-client-key")
                    .status(ReservationStatus.RESERVED)
                    .seatCount(1)
                    .expiresAt(expiresAt)
                    .build();
            resA.addItem(attachedSeatA);
            SeatReservation saved = seatReservationRepository.saveAndFlush(resA);

            attachedSeatA.setStatus(SeatStatus.LOCKED);
            attachedSeatA.setActiveReservation(saved);
            attachedSeatA.setLockedByBookingId(bookingA);
            attachedSeatA.setLockExpiresAt(expiresAt);
            showSeatRepository.saveAndFlush(attachedSeatA);
            return saved.getId();
        });

        transactionTemplate.executeWithoutResult(status -> {
            ShowInventory attachedShowB = showInventoryRepository.getReferenceById(showB.getShowId());
            seatReservationRepository.saveAndFlush(SeatReservation.builder()
                    .bookingId(bookingB)
                    .show(attachedShowB)
                    .idempotencyKey("shared-client-key")
                    .status(ReservationStatus.RESERVED)
                    .seatCount(1)
                    .expiresAt(expiresAt)
                    .build());

            ShowInventory attachedShowA = showInventoryRepository.getReferenceById(showA.getShowId());
            seatReservationRepository.saveAllAndFlush(List.of(
                    SeatReservation.builder()
                            .bookingId(UUID.randomUUID())
                            .show(attachedShowA)
                            .idempotencyKey(null)
                            .status(ReservationStatus.RESERVED)
                            .seatCount(1)
                            .expiresAt(expiresAt)
                            .build(),
                    SeatReservation.builder()
                            .bookingId(UUID.randomUUID())
                            .show(attachedShowA)
                            .idempotencyKey("   ")
                            .status(ReservationStatus.RESERVED)
                            .seatCount(1)
                            .expiresAt(expiresAt)
                            .build()
            ));
        });

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            ShowInventory attachedShowA = showInventoryRepository.getReferenceById(showA.getShowId());
            seatReservationRepository.saveAndFlush(SeatReservation.builder()
                    .bookingId(UUID.randomUUID())
                    .show(attachedShowA)
                    .idempotencyKey("shared-client-key")
                    .status(ReservationStatus.RESERVED)
                    .seatCount(1)
                    .expiresAt(expiresAt)
                    .build());
        })).isInstanceOf(DataIntegrityViolationException.class);

        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            ShowInventory attachedShowA = showInventoryRepository.getReferenceById(showA.getShowId());
            seatReservationRepository.saveAndFlush(SeatReservation.builder()
                    .bookingId(bookingA)
                    .show(attachedShowA)
                    .idempotencyKey("distinct-key")
                    .status(ReservationStatus.RESERVED)
                    .seatCount(1)
                    .expiresAt(expiresAt)
                    .build());
        })).isInstanceOf(DataIntegrityViolationException.class);

        // Blank non-null idempotency key rejected by CHECK constraint
        assertThatThrownBy(() -> jdbcTemplate.update(
                """
                INSERT INTO seat_reservations (
                    id, booking_id, show_id, idempotency_key, status, seat_count, expires_at, version, created_at, updated_at
                ) VALUES (?, ?, ?, '   ', 'RESERVED', 1, ?, 0, ?, ?)
                """,
                UUID.randomUUID(), UUID.randomUUID(), showA.getShowId(),
                Timestamp.from(expiresAt), Timestamp.from(expiresAt), Timestamp.from(expiresAt)
        )).isInstanceOf(DataIntegrityViolationException.class);

        // 3. ON DELETE RESTRICT: deleting an actively referenced seat_reservation fails cleanly
        assertThatThrownBy(() -> jdbcTemplate.update("DELETE FROM seat_reservations WHERE id = ?", resAId))
                .isInstanceOf(DataIntegrityViolationException.class);

        // 4. CHECK constraint chk_show_seat_hold_state rejects BOOKED without booked_at & LOCKED without expires_at
        Instant now = Instant.now();
        assertThatThrownBy(() -> jdbcTemplate.update(
                """
                INSERT INTO show_seats (
                    id, show_id, seat_number, row_label, column_number, seat_tier, price,
                    status, active_reservation_id, locked_by_booking_id, booked_at, version, created_at, updated_at
                ) VALUES (?, ?, 'C1', 'C', 1, 'REGULAR', 200.00, 'BOOKED', ?, ?, NULL, 0, ?, ?)
                """,
                UUID.randomUUID(), showA.getShowId(), resAId, bookingA, Timestamp.from(now), Timestamp.from(now)
        )).isInstanceOf(DataIntegrityViolationException.class);

        // 5. Valid LOCKED -> BOOKED transition succeeds and optimistic locking protects concurrent updates
        transactionTemplate.executeWithoutResult(status -> {
            ShowSeat locked = showSeatRepository.findById(seatShowA.getId()).orElseThrow();
            locked.setStatus(SeatStatus.BOOKED);
            locked.setBookedAt(Instant.now());
            showSeatRepository.saveAndFlush(locked);
        });

        // Unlock seat back to AVAILABLE and release reservation while retaining reservation-item audit snapshot
        transactionTemplate.executeWithoutResult(status -> {
            ShowSeat booked = showSeatRepository.findById(seatShowA.getId()).orElseThrow();
            booked.setStatus(SeatStatus.AVAILABLE);
            booked.setActiveReservation(null);
            booked.setLockedByBookingId(null);
            booked.setLockExpiresAt(null);
            booked.setBookedAt(null);
            showSeatRepository.saveAndFlush(booked);

            SeatReservation res = seatReservationRepository.findById(resAId).orElseThrow();
            res.setStatus(ReservationStatus.RELEASED);
            res.setReleasedAt(Instant.now());
            res.setReleaseReason("Booking cancelled");
            seatReservationRepository.saveAndFlush(res);
        });

        transactionTemplate.executeWithoutResult(status -> {
            ShowSeat reloadedSeat = showSeatRepository.findById(seatShowA.getId()).orElseThrow();
            assertThat(reloadedSeat.getStatus()).isEqualTo(SeatStatus.AVAILABLE);
            assertThat(reloadedSeat.getActiveReservation()).isNull();
            assertThat(reloadedSeat.getBookedAt()).isNull();

            SeatReservation reloadedRes = seatReservationRepository.findWithItemsByBookingId(bookingA).orElseThrow();
            assertThat(reloadedRes.getStatus()).isEqualTo(ReservationStatus.RELEASED);
            assertThat(reloadedRes.getItems()).extracting("seatNumber").containsExactly("A1");
        });

        // Optimistic locking check on real PostgreSQL 16
        ShowSeat staleCopy = transactionTemplate.execute(s -> showSeatRepository.findById(seatShowA.getId()).orElseThrow());
        transactionTemplate.executeWithoutResult(s -> {
            ShowSeat concurrent = showSeatRepository.findById(seatShowA.getId()).orElseThrow();
            concurrent.setPrice(new BigDecimal("275.00"));
            showSeatRepository.saveAndFlush(concurrent);
        });
        staleCopy.setPrice(new BigDecimal("300.00"));
        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(s -> showSeatRepository.saveAndFlush(staleCopy)))
                .isInstanceOf(ObjectOptimisticLockingFailureException.class);
    }

    private ShowInventory createShowInventory(UUID showId, int totalSeats) {
        return showInventoryRepository.saveAndFlush(ShowInventory.builder()
                .showId(showId)
                .eventId(UUID.randomUUID())
                .screenId(UUID.randomUUID())
                .showStartTime(Instant.now().plus(2, ChronoUnit.DAYS))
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
