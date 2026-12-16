package com.screenly.inventory.service.impl;

import com.screenly.common.event.KafkaTopics;
import com.screenly.inventory.dto.request.CreateReservationRequest;
import com.screenly.inventory.dto.response.SeatReservationResponse;
import com.screenly.inventory.entity.ReservationStatus;
import com.screenly.inventory.entity.SeatReservation;
import com.screenly.inventory.entity.SeatStatus;
import com.screenly.inventory.entity.ShowInventory;
import com.screenly.inventory.entity.ShowInventoryStatus;
import com.screenly.inventory.entity.ShowSeat;
import com.screenly.inventory.event.InventoryOutboxWriter;
import com.screenly.inventory.exception.DownstreamServiceException;
import com.screenly.inventory.repository.ProcessedEventRepository;
import com.screenly.inventory.repository.SeatReservationRepository;
import com.screenly.inventory.repository.ShowInventoryRepository;
import com.screenly.inventory.repository.ShowSeatRepository;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SeatReservationRedisFailureTest {

    @Test
    void reserveFailsClosedWhenRedisIsUnavailableWithoutPersistingDbReservation() {
        StringRedisTemplate brokenRedis = mock(StringRedisTemplate.class);
        when(brokenRedis.execute(any(), anyList(), any(), any()))
                .thenThrow(new RedisConnectionFailureException("Redis connection refused"));
        RedisSeatLockService redisLockService = new RedisSeatLockService(brokenRedis);

        ShowInventoryRepository showRepo = mock(ShowInventoryRepository.class);
        ShowSeatRepository seatRepo = mock(ShowSeatRepository.class);
        SeatReservationRepository reservationRepo = mock(SeatReservationRepository.class);
        ProcessedEventRepository processedRepo = mock(ProcessedEventRepository.class);
        InventoryOutboxWriter outboxWriter = mock(InventoryOutboxWriter.class);

        SeatReservationTransactionService txService = new SeatReservationTransactionService(
                showRepo, seatRepo, reservationRepo, processedRepo, outboxWriter
        );
        SeatReservationServiceImpl reservationService = new SeatReservationServiceImpl(txService, redisLockService);

        UUID showId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();
        ShowInventory show = ShowInventory.builder()
                .showId(showId)
                .eventId(UUID.randomUUID())
                .screenId(UUID.randomUUID())
                .showStartTime(Instant.now().plus(1, ChronoUnit.DAYS))
                .totalSeats(1)
                .status(ShowInventoryStatus.ACTIVE)
                .build();
        ShowSeat seat = ShowSeat.builder()
                .id(UUID.randomUUID())
                .show(show)
                .seatNumber("A1")
                .rowLabel("A")
                .columnNumber(1)
                .seatTier("REGULAR")
                .price(new BigDecimal("250.00"))
                .status(SeatStatus.AVAILABLE)
                .build();

        when(reservationRepo.findWithItemsByBookingId(bookingId)).thenReturn(Optional.empty());
        when(showRepo.findById(showId)).thenReturn(Optional.of(show));
        when(seatRepo.findAllByShowShowIdAndSeatNumberInOrderBySeatNumberAsc(showId, List.of("A1")))
                .thenReturn(List.of(seat));

        assertThatThrownBy(() -> reservationService.reserveSeats(
                new CreateReservationRequest(bookingId, showId, List.of("A1"), 300),
                "idem-redis-down",
                "corr-down"))
                .isInstanceOf(DownstreamServiceException.class);

        verify(reservationRepo, never()).saveAndFlush(any());
        verify(seatRepo, never()).saveAllAndFlush(any());
    }

    @Test
    void releaseAndExpiryPersistDbStateCleanlyEvenWhenRedisIsUnavailable() {
        StringRedisTemplate brokenRedis = mock(StringRedisTemplate.class);
        when(brokenRedis.execute(any(), anyList(), any()))
                .thenThrow(new RedisConnectionFailureException("Redis temporarily unavailable"));
        RedisSeatLockService redisLockService = new RedisSeatLockService(brokenRedis);

        ShowInventoryRepository showRepo = mock(ShowInventoryRepository.class);
        ShowSeatRepository seatRepo = mock(ShowSeatRepository.class);
        SeatReservationRepository reservationRepo = mock(SeatReservationRepository.class);
        ProcessedEventRepository processedRepo = mock(ProcessedEventRepository.class);
        InventoryOutboxWriter outboxWriter = mock(InventoryOutboxWriter.class);

        SeatReservationTransactionService txService = new SeatReservationTransactionService(
                showRepo, seatRepo, reservationRepo, processedRepo, outboxWriter
        );
        SeatReservationServiceImpl reservationService = new SeatReservationServiceImpl(txService, redisLockService);
        SeatReservationExpirationExecutor expirationExecutor = new SeatReservationExpirationExecutor(txService, redisLockService);

        UUID showId = UUID.randomUUID();
        UUID relBookingId = UUID.randomUUID();
        UUID expBookingId = UUID.randomUUID();
        ShowInventory show = ShowInventory.builder()
                .showId(showId).eventId(UUID.randomUUID()).screenId(UUID.randomUUID())
                .showStartTime(Instant.now().plus(1, ChronoUnit.DAYS)).totalSeats(2).status(ShowInventoryStatus.ACTIVE).build();

        SeatReservation relRes = SeatReservation.builder()
                .id(UUID.randomUUID()).bookingId(relBookingId).show(show).status(ReservationStatus.RESERVED)
                .seatCount(1).expiresAt(Instant.now().plusSeconds(200)).build();
        ShowSeat relSeat = ShowSeat.builder()
                .id(UUID.randomUUID()).show(show).seatNumber("A1").rowLabel("A").columnNumber(1)
                .seatTier("REGULAR").price(new BigDecimal("200.00")).status(SeatStatus.LOCKED)
                .activeReservation(relRes).lockedByBookingId(relBookingId).lockExpiresAt(relRes.getExpiresAt()).build();
        relRes.addItem(relSeat);

        when(reservationRepo.findForUpdateByBookingId(relBookingId)).thenReturn(Optional.of(relRes));
        when(seatRepo.findAllForUpdateByActiveReservationId(relRes.getId())).thenReturn(List.of(relSeat));
        when(reservationRepo.saveAndFlush(any())).thenAnswer(inv -> inv.getArgument(0));

        SeatReservationResponse released = reservationService.releaseReservation(relBookingId, "Redis outage release", "corr-1");
        assertThat(released.status()).isEqualTo("RELEASED");
        assertThat(relSeat.getStatus()).isEqualTo(SeatStatus.AVAILABLE);

        SeatReservation expRes = SeatReservation.builder()
                .id(UUID.randomUUID()).bookingId(expBookingId).show(show).status(ReservationStatus.RESERVED)
                .seatCount(1).expiresAt(Instant.now().minusSeconds(30)).build();
        ShowSeat expSeat = ShowSeat.builder()
                .id(UUID.randomUUID()).show(show).seatNumber("A2").rowLabel("A").columnNumber(2)
                .seatTier("REGULAR").price(new BigDecimal("200.00")).status(SeatStatus.LOCKED)
                .activeReservation(expRes).lockedByBookingId(expBookingId).lockExpiresAt(expRes.getExpiresAt()).build();
        expRes.addItem(expSeat);

        when(reservationRepo.claimExpiredReservationsBatch(any(), eq(10))).thenReturn(List.of(expRes));
        when(seatRepo.findAllForUpdateByActiveReservationId(expRes.getId())).thenReturn(List.of(expSeat));

        int expiredCount = expirationExecutor.processDueExpirations(10);
        assertThat(expiredCount).isEqualTo(1);
        assertThat(expRes.getStatus()).isEqualTo(ReservationStatus.EXPIRED);
        assertThat(expSeat.getStatus()).isEqualTo(SeatStatus.AVAILABLE);
        verify(outboxWriter).enqueue(eq("SeatReservation"), eq(expBookingId.toString()),
                eq("SeatsExpiredEvent"), eq(KafkaTopics.SEATS_EXPIRED), any(), any());
    }
}
