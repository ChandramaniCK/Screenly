package com.screenly.booking.service.impl;

import com.screenly.booking.client.CatalogClient;
import com.screenly.booking.client.CatalogSeatTemplateDto;
import com.screenly.booking.client.CatalogShowDto;
import com.screenly.booking.client.SeatInventoryClient;
import com.screenly.booking.client.SeatReservationRequest;
import com.screenly.booking.client.SeatReservationResponse;
import com.screenly.booking.dto.request.CancelBookingRequest;
import com.screenly.booking.dto.request.CreateBookingRequest;
import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.dto.response.BookingSeatResponse;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.booking.mapper.BookingMapper;
import com.screenly.booking.repository.BookingRepository;
import com.screenly.booking.repository.BookingSeatProjection;
import com.screenly.booking.repository.BookingSeatRepository;
import com.screenly.booking.service.BookingService;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ForbiddenException;
import com.screenly.common.exception.UnauthorizedException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.data.domain.PageImpl;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Pageable;
import org.springframework.data.domain.Sort;
import org.springframework.test.util.ReflectionTestUtils;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class BookingServiceImplTest {

    @Mock
    private BookingRepository bookingRepository;
    @Mock
    private BookingSeatRepository bookingSeatRepository;
    @Mock
    private BookingTransactionService transactionService;
    @Mock
    private CatalogClient catalogClient;
    @Mock
    private SeatInventoryClient seatInventoryClient;
    @Mock
    private SeatReleaseExecutor seatReleaseExecutor;
    @Spy
    private BookingMapper bookingMapper = new BookingMapper();

    @InjectMocks
    private BookingServiceImpl bookingService;

    private UUID showId;
    private UUID screenId;
    private UUID userId;

    @BeforeEach
    void setUp() {
        showId = UUID.randomUUID();
        screenId = UUID.randomUUID();
        userId = UUID.randomUUID();
        ReflectionTestUtils.setField(bookingService, "reservationTtlSeconds", 300);
        ReflectionTestUtils.setField(bookingService, "reservationMode", "SYNC_HTTP");
    }

    @Test
    void createBookingInSyncModeShouldComputePriceAndReserveViaHttpWithoutAsyncOutboxCommand() {
        CatalogShowDto show = sampleShow("SCHEDULED", Instant.now().plus(2, ChronoUnit.HOURS), new BigDecimal("1.50"));
        when(catalogClient.getShow(showId, "corr-1")).thenReturn(show);
        when(catalogClient.getScreenSeats(screenId, "corr-1")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", new BigDecimal("200.00")),
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A2", "A", 2, "VIP", new BigDecimal("400.00"))
        ));
        when(bookingRepository.existsByBookingReference(any())).thenReturn(false);

        UUID bookingId = UUID.randomUUID();
        Instant lockExpires = Instant.now().plusSeconds(300);
        BookingResponse pending = sampleResponse(bookingId, BookingStatus.PENDING_SEAT_LOCK, new BigDecimal("900.00"));
        BookingResponse awaiting = sampleResponse(bookingId, BookingStatus.AWAITING_PAYMENT, new BigDecimal("900.00"));

        when(transactionService.createPendingBooking(
                any(), eq(userId), eq("user@screenly.dev"), isNull(), isNull(),
                eq(show), any(), eq(new BigDecimal("900.00")), any(), eq(false), eq("corr-1")))
                .thenReturn(pending);
        when(seatInventoryClient.reserveSeats(any(SeatReservationRequest.class), eq(bookingId.toString()), eq("corr-1")))
                .thenReturn(new SeatReservationResponse(bookingId, showId, "RESERVED", List.of("A1", "A2"), lockExpires));
        when(transactionService.markAwaitingPayment(bookingId, lockExpires, "corr-1"))
                .thenReturn(new BookingTransactionService.AwaitingPaymentResult(awaiting, true, BookingStatus.AWAITING_PAYMENT));

        BookingResponse result = bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("a1", "A2")),
                userId,
                "user@screenly.dev",
                "corr-1"
        );

        assertThat(result.status()).isEqualTo(BookingStatus.AWAITING_PAYMENT);
        assertThat(result.totalAmount()).isEqualByComparingTo("900.00");
        ArgumentCaptor<SeatReservationRequest> reqCaptor = ArgumentCaptor.forClass(SeatReservationRequest.class);
        verify(seatInventoryClient).reserveSeats(reqCaptor.capture(), eq(bookingId.toString()), eq("corr-1"));
        assertThat(reqCaptor.getValue().seatNumbers()).containsExactly("A1", "A2");
    }

    @Test
    void createBookingInAsyncModeShouldEmitReservationRequestAndSkipSyncHttp() {
        ReflectionTestUtils.setField(bookingService, "reservationMode", "ASYNC_EVENT");
        CatalogShowDto show = sampleShow("SCHEDULED", Instant.now().plus(2, ChronoUnit.HOURS), BigDecimal.ONE);
        when(catalogClient.getShow(showId, "corr-async")).thenReturn(show);
        when(catalogClient.getScreenSeats(screenId, "corr-async")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", new BigDecimal("200.00"))
        ));
        when(bookingRepository.existsByBookingReference(any())).thenReturn(false);

        UUID bookingId = UUID.randomUUID();
        BookingResponse pending = sampleResponse(bookingId, BookingStatus.PENDING_SEAT_LOCK, new BigDecimal("200.00"));
        when(transactionService.createPendingBooking(
                any(), eq(userId), eq("user@screenly.dev"), isNull(), isNull(),
                eq(show), any(), eq(new BigDecimal("200.00")), any(), eq(true), eq("corr-async")))
                .thenReturn(pending);

        BookingService.CreateBookingResult result = bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")),
                userId,
                "user@screenly.dev",
                null,
                "corr-async"
        );

        assertThat(result.replayed()).isFalse();
        assertThat(result.booking().status()).isEqualTo(BookingStatus.PENDING_SEAT_LOCK);
        verify(seatInventoryClient, never()).reserveSeats(any(), any(), any());
    }

    @Test
    void createBookingShouldRejectDuplicateInvalidPastOrCancelledShows() {
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "", "corr-1"))
                .isInstanceOf(UnauthorizedException.class);

        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1", "a1")), userId, "u@screenly.dev", "corr-1"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("Duplicate seat");

        when(catalogClient.getShow(showId, "corr-1"))
                .thenReturn(sampleShow("CANCELLED", Instant.now().plus(1, ChronoUnit.HOURS), BigDecimal.ONE));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-1"))
                .isInstanceOf(BadRequestException.class);

        when(catalogClient.getShow(showId, "corr-1"))
                .thenReturn(sampleShow("SCHEDULED", Instant.now().minus(5, ChronoUnit.MINUTES), BigDecimal.ONE));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-1"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("past or already started");

        when(catalogClient.getShow(showId, "corr-1"))
                .thenReturn(sampleShow("SCHEDULED", Instant.now().plus(2, ChronoUnit.HOURS), BigDecimal.ONE));
        when(catalogClient.getScreenSeats(screenId, "corr-1")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", new BigDecimal("200.00"))
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("Z9")), userId, "u@screenly.dev", "corr-1"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("Seat does not exist");
    }

    @Test
    void createBookingShouldCompensateOnSeatConflictTimeoutAndInflightCancel() {
        CatalogShowDto show = sampleShow("SCHEDULED", Instant.now().plus(2, ChronoUnit.HOURS), BigDecimal.ONE);
        when(catalogClient.getShow(showId, "corr-1")).thenReturn(show);
        when(catalogClient.getScreenSeats(screenId, "corr-1")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", new BigDecimal("200.00"))
        ));
        when(bookingRepository.existsByBookingReference(any())).thenReturn(false);

        UUID bookingId = UUID.randomUUID();
        BookingResponse pending = sampleResponse(bookingId, BookingStatus.PENDING_SEAT_LOCK, new BigDecimal("200.00"));
        when(transactionService.createPendingBooking(any(), any(), any(), any(), any(), any(), any(), any(), any(), eq(false), any()))
                .thenReturn(pending);

        when(seatInventoryClient.reserveSeats(any(), eq(bookingId.toString()), eq("corr-1")))
                .thenThrow(new ConflictException("SEATS_UNAVAILABLE", "Seat A1 taken"));

        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-1"))
                .isInstanceOf(ConflictException.class);
        verify(transactionService).markReservationFailed(bookingId, "Seat A1 taken", false, "corr-1");
        verify(seatReleaseExecutor, never()).executeImmediateRelease(any(), any());

        when(seatInventoryClient.reserveSeats(any(), eq(bookingId.toString()), eq("corr-1")))
                .thenThrow(new DownstreamServiceException("Timeout"));

        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-1"))
                .isInstanceOf(DownstreamServiceException.class);
        verify(transactionService).markReservationFailed(
                eq(bookingId),
                eq("Seat reservation timed out or service unavailable"),
                eq(true),
                eq("corr-1")
        );
        verify(seatReleaseExecutor).executeImmediateRelease(bookingId, "corr-1");

        // In-flight cancel: reserveSeats succeeded in inventory, but booking was cancelled concurrently
        Instant lockExpires = Instant.now().plusSeconds(300);
        when(seatInventoryClient.reserveSeats(any(), eq(bookingId.toString()), eq("corr-1")))
                .thenReturn(new SeatReservationResponse(bookingId, showId, "RESERVED", List.of("A1"), lockExpires));
        when(transactionService.markAwaitingPayment(bookingId, lockExpires, "corr-1"))
                .thenReturn(new BookingTransactionService.AwaitingPaymentResult(
                        sampleResponse(bookingId, BookingStatus.CANCELLED, new BigDecimal("200.00")),
                        false,
                        BookingStatus.CANCELLED
                ));

        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-1"))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("cancelled while seat reservation was in progress");
        verify(transactionService).scheduleCompensatingRelease(eq(bookingId), any());
        verify(seatReleaseExecutor, times(2)).executeImmediateRelease(bookingId, "corr-1");
    }

    @Test
    void idempotencyKeyShouldReplayMatchingRequestAndRejectMismatch() throws Exception {
        String key = "client-key-123";
        String canonical = showId + "|A1,A2";
        String hash = HexFormat.of().formatHex(
                MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8))
        );
        Booking existing = Booking.builder()
                .id(UUID.randomUUID())
                .bookingReference("SCR-20261214-IDEM")
                .userId(userId)
                .userEmail("u@screenly.dev")
                .idempotencyKey(key)
                .requestHash(hash)
                .showId(showId)
                .eventId(UUID.randomUUID())
                .eventTitle("Stars")
                .venueName("IMAX")
                .screenName("Audi 1")
                .showStartTime(Instant.now().plus(1, ChronoUnit.DAYS))
                .totalAmount(new BigDecimal("400.00"))
                .currency("INR")
                .status(BookingStatus.AWAITING_PAYMENT)
                .expiresAt(Instant.now().plusSeconds(300))
                .build();

        when(bookingRepository.findWithSeatsByUserIdAndIdempotencyKey(userId, key)).thenReturn(Optional.of(existing));

        BookingService.CreateBookingResult replay = bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A2", "A1")),
                userId,
                "u@screenly.dev",
                key,
                "corr-replay"
        );
        assertThat(replay.replayed()).isTrue();
        assertThat(replay.booking().id()).isEqualTo(existing.getId());
        verify(catalogClient, never()).getShow(any(), any());
        verify(seatInventoryClient, never()).reserveSeats(any(), any(), any());

        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("B1")),
                userId,
                "u@screenly.dev",
                key,
                "corr-mismatch"
        )).isInstanceOf(ConflictException.class)
                .hasMessageContaining("different booking request");
    }

    @Test
    void getBookingShouldEnforceOwnershipAndCancelShouldRetryOptimisticLockAndBeIdempotent() {
        UUID bookingId = UUID.randomUUID();
        UUID otherUser = UUID.randomUUID();
        Booking booking = Booking.builder()
                .id(bookingId).bookingReference("SCR-20261214-AAAA").userId(userId).userEmail("u@screenly.dev")
                .showId(showId).eventId(UUID.randomUUID()).eventTitle("Stars").venueName("IMAX").screenName("Audi 1")
                .showStartTime(Instant.now().plus(1, ChronoUnit.DAYS)).totalAmount(new BigDecimal("200.00"))
                .currency("INR").status(BookingStatus.AWAITING_PAYMENT).expiresAt(Instant.now().plusSeconds(300))
                .build();
        when(bookingRepository.findWithSeatsById(bookingId)).thenReturn(Optional.of(booking));

        assertThatThrownBy(() -> bookingService.getBookingById(bookingId, otherUser, false))
                .isInstanceOf(ForbiddenException.class);
        assertThat(bookingService.getBookingById(bookingId, otherUser, true).id()).isEqualTo(bookingId);

        BookingResponse cancelled = sampleResponse(bookingId, BookingStatus.CANCELLED, new BigDecimal("200.00"));
        when(transactionService.cancelBooking(bookingId, userId, false, "Change of plans", "corr-2"))
                .thenThrow(new OptimisticLockingFailureException("Concurrent @Version bump"))
                .thenReturn(new BookingTransactionService.CancelResult(
                        new BookingTransactionService.CancelResult.BookingResponseWrapper(cancelled), true))
                .thenReturn(new BookingTransactionService.CancelResult(
                        new BookingTransactionService.CancelResult.BookingResponseWrapper(cancelled), false));

        BookingResponse firstCancel = bookingService.cancelBooking(bookingId, new CancelBookingRequest("Change of plans"), userId, false, "corr-2");
        assertThat(firstCancel.status()).isEqualTo(BookingStatus.CANCELLED);

        BookingResponse secondCancel = bookingService.cancelBooking(bookingId, new CancelBookingRequest("Change of plans"), userId, false, "corr-2");
        assertThat(secondCancel.status()).isEqualTo(BookingStatus.CANCELLED);
        verify(transactionService, times(3)).cancelBooking(bookingId, userId, false, "Change of plans", "corr-2");
        verify(seatReleaseExecutor, times(1)).executeImmediateRelease(bookingId, "corr-2");
    }

    @Test
    void createBookingShouldRejectMalformedNullOrNegativeCatalogResponsesWith503() {
        Instant futureStart = Instant.now().plus(2, ChronoUnit.HOURS);

        // Null / negative / excessive priceMultiplier -> DownstreamServiceException (503)
        for (BigDecimal badMultiplier : new BigDecimal[]{null, BigDecimal.ZERO, new BigDecimal("-1.00"), new BigDecimal("10.01")}) {
            when(catalogClient.getShow(showId, "corr-cat"))
                    .thenReturn(sampleShow("SCHEDULED", futureStart, badMultiplier));
            assertThatThrownBy(() -> bookingService.createBooking(
                    new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                    .isInstanceOf(DownstreamServiceException.class);
        }

        // Mismatched show ID / blank metadata / invalid endTime <= startTime -> DownstreamServiceException (503)
        when(catalogClient.getShow(showId, "corr-cat")).thenReturn(new CatalogShowDto(
                UUID.randomUUID(), UUID.randomUUID(), "Horizon", "MOVIE",
                UUID.randomUUID(), "IMAX", "Road", "City",
                screenId, "Audi 1", LocalDate.now().plusDays(1),
                futureStart, futureStart.plus(2, ChronoUnit.HOURS),
                BigDecimal.ONE, new BigDecimal("200.00"), "SCHEDULED"
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getShow(showId, "corr-cat")).thenReturn(new CatalogShowDto(
                showId, UUID.randomUUID(), "  ", "MOVIE",
                UUID.randomUUID(), "IMAX", "Road", "City",
                screenId, "Audi 1", LocalDate.now().plusDays(1),
                futureStart, futureStart.plus(2, ChronoUnit.HOURS),
                BigDecimal.ONE, new BigDecimal("200.00"), "SCHEDULED"
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getShow(showId, "corr-cat")).thenReturn(new CatalogShowDto(
                showId, UUID.randomUUID(), "Horizon", "MOVIE",
                UUID.randomUUID(), "IMAX", "Road", "City",
                screenId, "Audi 1", LocalDate.now().plusDays(1),
                futureStart, futureStart,
                BigDecimal.ONE, new BigDecimal("200.00"), "SCHEDULED"
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        // Null defaultPrice and negative defaultPrice -> DownstreamServiceException (503)
        when(catalogClient.getShow(showId, "corr-cat"))
                .thenReturn(sampleShow("SCHEDULED", futureStart, BigDecimal.ONE));
        when(catalogClient.getScreenSeats(screenId, "corr-cat")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", null)
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getScreenSeats(screenId, "corr-cat")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", new BigDecimal("-50.00"))
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        // Oversized userEmail rejected cleanly as UnauthorizedException
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "x".repeat(150) + "@screenly.dev", "corr-cat"))
                .isInstanceOf(UnauthorizedException.class);

        // Null show / null eventId / null screenId -> 503
        when(catalogClient.getShow(showId, "corr-cat")).thenReturn(null);
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getShow(showId, "corr-cat")).thenReturn(new CatalogShowDto(
                showId, null, "Horizon", "MOVIE", UUID.randomUUID(), "IMAX", "Road", "City",
                screenId, "Audi 1", LocalDate.now().plusDays(1),
                futureStart, futureStart.plus(2, ChronoUnit.HOURS), BigDecimal.ONE, new BigDecimal("200.00"), "SCHEDULED"
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getShow(showId, "corr-cat")).thenReturn(new CatalogShowDto(
                showId, UUID.randomUUID(), "Horizon", "MOVIE", UUID.randomUUID(), "IMAX", "Road", "City",
                null, "Audi 1", LocalDate.now().plusDays(1),
                futureStart, futureStart.plus(2, ChronoUnit.HOURS), BigDecimal.ONE, new BigDecimal("200.00"), "SCHEDULED"
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        // Null seat template list, null entry, blank seatNumber, null/mismatched template screenId, invalid seatTier, and overflow
        when(catalogClient.getShow(showId, "corr-cat")).thenReturn(sampleShow("SCHEDULED", futureStart, BigDecimal.ONE));
        when(catalogClient.getScreenSeats(screenId, "corr-cat")).thenReturn(null);
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getScreenSeats(screenId, "corr-cat")).thenReturn(java.util.Arrays.asList(
                (CatalogSeatTemplateDto) null
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getScreenSeats(screenId, "corr-cat")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), null, "A1", "A", 1, "REGULAR", new BigDecimal("200.00"))
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getScreenSeats(screenId, "corr-cat")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), UUID.randomUUID(), "A1", "A", 1, "REGULAR", new BigDecimal("200.00"))
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getScreenSeats(screenId, "corr-cat")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "T".repeat(31), new BigDecimal("200.00"))
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        when(catalogClient.getScreenSeats(screenId, "corr-cat")).thenReturn(List.of(
                new CatalogSeatTemplateDto(UUID.randomUUID(), screenId, "A1", "A", 1, "REGULAR", new BigDecimal("100000000.00"))
        ));
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);

        // Oversized Idempotency-Key (>128) throws 400 INVALID_IDEMPOTENCY_KEY
        assertThatThrownBy(() -> bookingService.createBooking(
                new CreateBookingRequest(showId, List.of("A1")), userId, "u@screenly.dev", "k".repeat(129), "corr-idem"))
                .isInstanceOf(BadRequestException.class)
                .extracting(ex -> ((BadRequestException) ex).getErrorCode())
                .isEqualTo("INVALID_IDEMPOTENCY_KEY");
    }

    @Test
    void listUserBookingsShouldRejectInvalidPaginationAndSortAndBatchLoadSeats() {
        assertThatThrownBy(() -> bookingService.listUserBookings(userId, -1, 20))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("negative");
        assertThatThrownBy(() -> bookingService.listUserBookings(userId, 0, 0))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("between 1 and 50");
        assertThatThrownBy(() -> bookingService.listUserBookings(userId, 0, 51))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("between 1 and 50");
        assertThatThrownBy(() -> bookingService.listUserBookings(userId, 0, 20, "secretField", "desc"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("Unsupported sort field");
        assertThatThrownBy(() -> bookingService.listUserBookings(userId, 0, 20, "", "desc"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("Unsupported sort field");
        assertThatThrownBy(() -> bookingService.listUserBookings(userId, 0, 20, "createdAt", "sideways"))
                .isInstanceOf(BadRequestException.class)
                .hasMessageContaining("Sort direction");

        assertThatThrownBy(() -> bookingService.getBookingByReference(null, userId, false))
                .isInstanceOf(BadRequestException.class);
        assertThatThrownBy(() -> bookingService.getBookingByReference("---", userId, false))
                .isInstanceOf(BadRequestException.class);

        UUID b1Id = UUID.randomUUID();
        UUID b2Id = UUID.randomUUID();
        Booking b1 = Booking.builder()
                .id(b1Id).bookingReference("SCR-20261214-0001").userId(userId).userEmail("u@screenly.dev")
                .showId(showId).eventId(UUID.randomUUID()).eventTitle("Stars").venueName("IMAX").screenName("Audi 1")
                .showStartTime(Instant.now().plus(2, ChronoUnit.HOURS)).totalAmount(new BigDecimal("400.00"))
                .currency("INR").status(BookingStatus.AWAITING_PAYMENT).expiresAt(Instant.now().plusSeconds(300))
                .build();
        Booking b2 = Booking.builder()
                .id(b2Id).bookingReference("SCR-20261214-0002").userId(userId).userEmail("u@screenly.dev")
                .showId(showId).eventId(UUID.randomUUID()).eventTitle("Comedy").venueName("Club").screenName("Stage")
                .showStartTime(Instant.now().plus(3, ChronoUnit.HOURS)).totalAmount(new BigDecimal("200.00"))
                .currency("INR").status(BookingStatus.CONFIRMED).expiresAt(Instant.now().plusSeconds(300))
                .build();

        Pageable expectedPageable = PageRequest.of(0, 20, Sort.by(
                new Sort.Order(Sort.Direction.ASC, "totalAmount"),
                new Sort.Order(Sort.Direction.ASC, "id")
        ));
        when(bookingRepository.findAllByUserId(userId, expectedPageable))
                .thenReturn(new PageImpl<>(List.of(b2, b1), expectedPageable, 2));
        when(bookingSeatRepository.findSeatProjectionsByBookingIds(List.of(b2Id, b1Id)))
                .thenReturn(List.of(
                        new BookingSeatProjection(b1Id, UUID.randomUUID(), "A1", "VIP", new BigDecimal("200.00")),
                        new BookingSeatProjection(b1Id, UUID.randomUUID(), "A2", "VIP", new BigDecimal("200.00")),
                        new BookingSeatProjection(b2Id, UUID.randomUUID(), "B1", "REGULAR", new BigDecimal("200.00"))
                ));

        PageResponse<BookingResponse> result = bookingService.listUserBookings(userId, 0, 20, "totalAmount", "asc");
        assertThat(result.content()).hasSize(2);
        assertThat(result.content().get(0).seats()).extracting(BookingSeatResponse::seatNumber).containsExactly("B1");
        assertThat(result.content().get(1).seats()).extracting(BookingSeatResponse::seatNumber).containsExactly("A1", "A2");
        verify(bookingSeatRepository, times(1)).findSeatProjectionsByBookingIds(List.of(b2Id, b1Id));

        // showStartTime and status allowlisted sorts
        Pageable showStartPageable = PageRequest.of(0, 1, Sort.by(
                new Sort.Order(Sort.Direction.ASC, "showStartTime"),
                new Sort.Order(Sort.Direction.ASC, "id")
        ));
        when(bookingRepository.findAllByUserId(userId, showStartPageable))
                .thenReturn(new PageImpl<>(List.of(), showStartPageable, 0));
        assertThat(bookingService.listUserBookings(userId, 0, 1, "showStartTime", "asc").content()).isEmpty();

        Pageable statusPageable = PageRequest.of(0, 50, Sort.by(
                new Sort.Order(Sort.Direction.DESC, "status"),
                new Sort.Order(Sort.Direction.DESC, "id")
        ));
        when(bookingRepository.findAllByUserId(userId, statusPageable))
                .thenReturn(new PageImpl<>(List.of(), statusPageable, 0));
        assertThat(bookingService.listUserBookings(userId, 0, 50, "status", "desc").content()).isEmpty();
    }

    private CatalogShowDto sampleShow(String status, Instant startTime, BigDecimal multiplier) {
        return new CatalogShowDto(
                showId, UUID.randomUUID(), "Horizon of Stars", "MOVIE",
                UUID.randomUUID(), "Grand IMAX", "Road", "Bengaluru",
                screenId, "Audi 1", LocalDate.now().plusDays(1),
                startTime, startTime.plus(2, ChronoUnit.HOURS),
                multiplier, new BigDecimal("200.00"), status
        );
    }

    private BookingResponse sampleResponse(UUID bookingId, BookingStatus status, BigDecimal total) {
        return new BookingResponse(
                bookingId, "SCR-20261214-TEST", userId, "user@screenly.dev",
                showId, UUID.randomUUID(), "Horizon of Stars", "Grand IMAX", "Audi 1",
                Instant.now().plus(2, ChronoUnit.HOURS), total, "INR", status,
                null, null, Instant.now().plusSeconds(300), null, null, Instant.now(), Instant.now(),
                List.of(new BookingSeatResponse(UUID.randomUUID(), "A1", "REGULAR", total))
        );
    }
}
