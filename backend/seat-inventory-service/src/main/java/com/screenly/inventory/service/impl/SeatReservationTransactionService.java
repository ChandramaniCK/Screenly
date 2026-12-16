package com.screenly.inventory.service.impl;

import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.SeatsExpiredEvent;
import com.screenly.common.event.payload.SeatsReservationFailedEvent;
import com.screenly.common.event.payload.SeatsReservedEvent;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.inventory.dto.response.SeatReservationResponse;
import com.screenly.inventory.entity.ReservationStatus;
import com.screenly.inventory.entity.SeatReservation;
import com.screenly.inventory.entity.SeatReservationItem;
import com.screenly.inventory.entity.SeatStatus;
import com.screenly.inventory.entity.ShowInventory;
import com.screenly.inventory.entity.ShowInventoryStatus;
import com.screenly.inventory.entity.ShowSeat;
import com.screenly.inventory.event.InventoryOutboxWriter;
import com.screenly.inventory.event.SeatReservationRequestedPayload;
import com.screenly.inventory.exception.SeatsUnavailableException;
import com.screenly.inventory.repository.ProcessedEventRepository;
import com.screenly.inventory.repository.SeatReservationRepository;
import com.screenly.inventory.repository.ShowInventoryRepository;
import com.screenly.inventory.repository.ShowSeatRepository;
import com.screenly.inventory.service.SeatReservationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Short transactional DB operations for seat reservation state transitions,
 * atomic outbox emission, processed-event deduplication, and FOR UPDATE SKIP LOCKED expiry.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SeatReservationTransactionService {

    private static final int MAX_REASON_LENGTH = 255;

    private final ShowInventoryRepository showInventoryRepository;
    private final ShowSeatRepository showSeatRepository;
    private final SeatReservationRepository seatReservationRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final InventoryOutboxWriter outboxWriter;

    public record ReservePrecheckResult(
            SeatReservationService.ReserveOutcome replayOutcome
    ) {
        public boolean isReplay() {
            return replayOutcome != null;
        }
    }

    public record ReleaseTxResult(
            SeatReservationResponse response,
            UUID showId,
            List<String> seatNumbers
    ) {
    }

    public record ConfirmTxResult(
            SeatReservationResponse response,
            UUID showId,
            List<String> seatNumbers
    ) {
    }

    public record ExpiredReservationResult(
            UUID bookingId,
            UUID showId,
            List<String> seatNumbers
    ) {
    }

    @Transactional(readOnly = true)
    public ReservePrecheckResult precheckSyncReservation(
            UUID bookingId,
            UUID showId,
            List<String> sortedSeats,
            String idempotencyKey,
            String requestHash
    ) {
        Optional<SeatReservation> byBooking = seatReservationRepository.findWithItemsByBookingId(bookingId);
        if (byBooking.isPresent()) {
            return new ReservePrecheckResult(validateExistingReservationReplay(
                    byBooking.get(), showId, idempotencyKey, requestHash
            ));
        }

        if (idempotencyKey != null) {
            Optional<SeatReservation> byIdempotency =
                    seatReservationRepository.findWithItemsByShowShowIdAndIdempotencyKey(showId, idempotencyKey);
            if (byIdempotency.isPresent()) {
                throw new ConflictException(
                        "IDEMPOTENCY_KEY_REUSED",
                        "Idempotency-Key has already been used for a different reservation"
                );
            }
        }

        validateShowAndAuthoritativeSeatAvailability(showId, sortedSeats, bookingId);
        return new ReservePrecheckResult(null);
    }

    @Transactional(readOnly = true)
    public Map<String, UUID> findProvablyStaleRedisLocks(UUID showId, Map<String, UUID> conflictOwners) {
        if (conflictOwners == null || conflictOwners.isEmpty()) {
            return Map.of();
        }
        Map<String, UUID> stale = new LinkedHashMap<>();
        for (Map.Entry<String, UUID> entry : conflictOwners.entrySet()) {
            String seatNumber = entry.getKey();
            UUID ownerBookingId = entry.getValue();
            Optional<SeatReservation> ownerRes = seatReservationRepository.findByBookingId(ownerBookingId);
            if (ownerRes.isEmpty()) {
                continue;
            }
            ReservationStatus status = ownerRes.get().getStatus();
            if (status != ReservationStatus.RELEASED && status != ReservationStatus.EXPIRED) {
                continue;
            }
            Optional<ShowSeat> seat = showSeatRepository.findByShowShowIdAndSeatNumber(showId, seatNumber);
            if (seat.isPresent() && seat.get().getStatus() == SeatStatus.AVAILABLE) {
                stale.put(seatNumber, ownerBookingId);
            }
        }
        return stale;
    }

    @Transactional
    public SeatReservationService.ReserveOutcome persistSyncReservationInDb(
            UUID bookingId,
            UUID showId,
            List<String> sortedSeats,
            String idempotencyKey,
            String requestHash,
            int ttlSeconds
    ) {
        Optional<SeatReservation> lockedExisting = seatReservationRepository.findForUpdateByBookingId(bookingId);
        if (lockedExisting.isPresent()) {
            SeatReservation existing = seatReservationRepository.findWithItemsByBookingId(bookingId)
                    .orElse(lockedExisting.get());
            return validateExistingReservationReplay(existing, showId, idempotencyKey, requestHash);
        }

        if (idempotencyKey != null) {
            Optional<SeatReservation> byIdempotency =
                    seatReservationRepository.findWithItemsByShowShowIdAndIdempotencyKey(showId, idempotencyKey);
            if (byIdempotency.isPresent()) {
                throw new ConflictException(
                        "IDEMPOTENCY_KEY_REUSED",
                        "Idempotency-Key has already been used for a different reservation"
                );
            }
        }

        SeatReservation saved = lockSeatsAndSaveReservation(
                bookingId, showId, sortedSeats, idempotencyKey, requestHash, currentMillis().plusSeconds(ttlSeconds)
        );
        return new SeatReservationService.ReserveOutcome(toResponse(saved, sortedSeats), false);
    }

    @Transactional
    public boolean persistAsyncReservationInDb(
            EventEnvelope<SeatReservationRequestedPayload> envelope,
            List<String> sortedSeats,
            String requestHash,
            Instant lockExpiresAt
    ) {
        SeatReservationRequestedPayload payload = envelope.payload();
        Instant now = currentMillis();
        String eventType = (envelope.eventType() != null && !envelope.eventType().isBlank())
                ? envelope.eventType()
                : "SeatReservationRequestedEvent";

        int inserted = processedEventRepository.insertIfAbsent(
                envelope.eventId(),
                eventType,
                payload.bookingId(),
                payload.showId(),
                now
        );
        if (inserted == 0) {
            return false;
        }

        Optional<SeatReservation> existingOpt = seatReservationRepository.findForUpdateByBookingId(payload.bookingId());
        Instant effectiveExpiry = lockExpiresAt.truncatedTo(ChronoUnit.MILLIS);
        List<String> reservedSeats = sortedSeats;

        if (existingOpt.isPresent()) {
            SeatReservation existing = seatReservationRepository.findWithItemsByBookingId(payload.bookingId())
                    .orElse(existingOpt.get());
            if (existing.getStatus() != ReservationStatus.RESERVED) {
                throw new ConflictException(
                        "RESERVATION_STATE_CONFLICT",
                        "Reservation is already in state: " + existing.getStatus()
                );
            }
            if (!existing.getShow().getShowId().equals(payload.showId())
                    || (existing.getRequestHash() != null && !existing.getRequestHash().equals(requestHash))) {
                throw new ConflictException("RESERVATION_CONFLICT", "Conflicting reservation already exists for booking");
            }
            effectiveExpiry = existing.getExpiresAt();
            reservedSeats = extractSeatNumbers(existing);
        } else {
            lockSeatsAndSaveReservation(
                    payload.bookingId(),
                    payload.showId(),
                    sortedSeats,
                    null,
                    requestHash,
                    effectiveExpiry
            );
        }

        SeatsReservedEvent reservedEvent = new SeatsReservedEvent(
                payload.bookingId(),
                payload.bookingReference(),
                payload.userId(),
                payload.userEmail(),
                payload.showId(),
                reservedSeats,
                payload.totalAmount(),
                payload.currency(),
                effectiveExpiry
        );
        outboxWriter.enqueue(
                "SeatReservation",
                payload.bookingId().toString(),
                "SeatsReservedEvent",
                KafkaTopics.SEATS_RESERVED,
                envelope.correlationId(),
                reservedEvent
        );
        return true;
    }

    @Transactional
    public void recordAsyncReservationFailure(
            EventEnvelope<SeatReservationRequestedPayload> envelope,
            List<String> requestedSeats,
            List<String> conflictingSeats,
            String reason
    ) {
        SeatReservationRequestedPayload payload = envelope.payload();
        Instant now = currentMillis();
        String eventType = (envelope.eventType() != null && !envelope.eventType().isBlank())
                ? envelope.eventType()
                : "SeatReservationRequestedEvent";

        int inserted = processedEventRepository.insertIfAbsent(
                envelope.eventId(),
                eventType,
                payload.bookingId(),
                payload.showId(),
                now
        );
        if (inserted == 0) {
            return;
        }

        Optional<SeatReservation> existing = seatReservationRepository.findByBookingId(payload.bookingId());
        if (existing.isPresent()
                && (existing.get().getStatus() == ReservationStatus.RESERVED
                || existing.get().getStatus() == ReservationStatus.CONFIRMED)) {
            log.info("Skipping SeatsReservationFailedEvent for booking {} because active reservation exists ({})",
                    payload.bookingId(), existing.get().getStatus());
            return;
        }

        SeatsReservationFailedEvent failedEvent = new SeatsReservationFailedEvent(
                payload.bookingId(),
                payload.bookingReference(),
                payload.showId(),
                requestedSeats,
                conflictingSeats != null ? conflictingSeats : List.of(),
                truncateReason(reason, "Requested seats could not be reserved")
        );
        outboxWriter.enqueue(
                "SeatReservation",
                payload.bookingId().toString(),
                "SeatsReservationFailedEvent",
                KafkaTopics.SEATS_RESERVATION_FAILED,
                envelope.correlationId(),
                failedEvent
        );
    }

    @Transactional(readOnly = true)
    public SeatReservationResponse getReservationStatus(UUID bookingId) {
        SeatReservation reservation = seatReservationRepository.findWithItemsByBookingId(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Seat reservation not found for booking: " + bookingId));
        return toResponse(reservation, extractSeatNumbers(reservation));
    }

    @Transactional
    public ConfirmTxResult confirmReservationInDb(UUID bookingId, String transactionReference) {
        SeatReservation reservation = seatReservationRepository.findForUpdateByBookingId(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Seat reservation not found for booking: " + bookingId));

        List<String> seatNumbers = extractSeatNumbers(reservation);
        if (reservation.getStatus() == ReservationStatus.CONFIRMED) {
            return new ConfirmTxResult(toResponse(reservation, seatNumbers), reservation.getShow().getShowId(), seatNumbers);
        }
        if (reservation.getStatus() == ReservationStatus.RELEASED) {
            throw new ConflictException(
                    "RESERVATION_RELEASED",
                    "Cannot confirm reservation because seats were already released"
            );
        }
        if (reservation.getStatus() == ReservationStatus.EXPIRED) {
            throw new ConflictException(
                    "RESERVATION_EXPIRED",
                    "Seat reservation has expired and cannot be confirmed"
            );
        }

        Instant now = currentMillis();
        if (!reservation.getExpiresAt().isAfter(now)) {
            throw new ConflictException(
                    "RESERVATION_EXPIRED",
                    "Seat reservation has expired and cannot be confirmed"
            );
        }

        List<ShowSeat> lockedSeats = showSeatRepository.findAllForUpdateByActiveReservationId(reservation.getId());
        if (lockedSeats.size() != reservation.getSeatCount()) {
            throw new ConflictException(
                    "RESERVATION_STATE_CONFLICT",
                    "Locked seat count mismatch while confirming booking: " + bookingId
            );
        }

        for (ShowSeat seat : lockedSeats) {
            if (seat.getStatus() != SeatStatus.LOCKED || !bookingId.equals(seat.getLockedByBookingId())) {
                throw new ConflictException(
                        "RESERVATION_STATE_CONFLICT",
                        "Seat " + seat.getSeatNumber() + " is not locked by booking " + bookingId
                );
            }
            seat.setStatus(SeatStatus.BOOKED);
            seat.setBookedAt(now);
            seat.setLockExpiresAt(null);
        }
        showSeatRepository.saveAllAndFlush(lockedSeats);

        reservation.setStatus(ReservationStatus.CONFIRMED);
        reservation.setConfirmedAt(now);
        SeatReservation saved = seatReservationRepository.saveAndFlush(reservation);

        List<String> confirmedSeats = lockedSeats.stream().map(ShowSeat::getSeatNumber).toList();
        return new ConfirmTxResult(toResponse(saved, confirmedSeats), saved.getShow().getShowId(), confirmedSeats);
    }

    @Transactional
    public ReleaseTxResult releaseReservationInDb(UUID bookingId, String reason) {
        SeatReservation reservation = seatReservationRepository.findForUpdateByBookingId(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Seat reservation not found for booking: " + bookingId));

        List<String> seatNumbers = extractSeatNumbers(reservation);
        UUID showId = reservation.getShow().getShowId();

        if (reservation.getStatus() == ReservationStatus.CONFIRMED) {
            throw new ConflictException(
                    "SEAT_RESERVATION_CONFIRMED",
                    "Seats are already permanently confirmed and cannot be released"
            );
        }
        if (reservation.getStatus() == ReservationStatus.RELEASED || reservation.getStatus() == ReservationStatus.EXPIRED) {
            return new ReleaseTxResult(toResponse(reservation, seatNumbers), showId, seatNumbers);
        }

        Instant now = currentMillis();
        unlockSeatsForReservation(reservation, bookingId);
        reservation.setStatus(ReservationStatus.RELEASED);
        reservation.setReleasedAt(now);
        reservation.setReleaseReason(truncateReason(reason, "Released by booking service"));
        SeatReservation saved = seatReservationRepository.saveAndFlush(reservation);

        return new ReleaseTxResult(toResponse(saved, seatNumbers), showId, seatNumbers);
    }

    @Transactional
    public Optional<ReleaseTxResult> processLifecycleReleaseEvent(
            UUID eventId,
            String eventType,
            UUID bookingId,
            UUID showId,
            String reason,
            boolean markAsExpired
    ) {
        Instant now = currentMillis();
        int inserted = processedEventRepository.insertIfAbsent(eventId, eventType, bookingId, showId, now);
        if (inserted == 0) {
            return Optional.empty();
        }

        Optional<SeatReservation> opt = seatReservationRepository.findForUpdateByBookingId(bookingId);
        if (opt.isEmpty()) {
            return Optional.empty();
        }
        SeatReservation reservation = opt.get();
        if (reservation.getStatus() == ReservationStatus.CONFIRMED) {
            log.warn("Ignoring {} release request for already CONFIRMED reservation {}", eventType, bookingId);
            return Optional.empty();
        }
        if (reservation.getStatus() == ReservationStatus.RELEASED || reservation.getStatus() == ReservationStatus.EXPIRED) {
            return Optional.empty();
        }

        List<String> seatNumbers = extractSeatNumbers(reservation);
        unlockSeatsForReservation(reservation, bookingId);
        if (markAsExpired) {
            reservation.setStatus(ReservationStatus.EXPIRED);
            reservation.setExpiredAt(now);
        } else {
            reservation.setStatus(ReservationStatus.RELEASED);
            reservation.setReleasedAt(now);
        }
        reservation.setReleaseReason(truncateReason(reason, eventType));
        SeatReservation saved = seatReservationRepository.saveAndFlush(reservation);
        return Optional.of(new ReleaseTxResult(
                toResponse(saved, seatNumbers),
                saved.getShow().getShowId(),
                seatNumbers
        ));
    }

    @Transactional
    public List<ExpiredReservationResult> expireOverdueBatch(int batchSize) {
        Instant now = currentMillis();
        List<SeatReservation> dueReservations =
                seatReservationRepository.claimExpiredReservationsBatch(now, Math.max(batchSize, 1));
        if (dueReservations.isEmpty()) {
            return List.of();
        }

        List<ExpiredReservationResult> results = new ArrayList<>(dueReservations.size());
        for (SeatReservation reservation : dueReservations) {
            if (reservation.getStatus() != ReservationStatus.RESERVED) {
                continue;
            }
            List<String> seatNumbers = unlockSeatsForReservation(reservation, reservation.getBookingId());
            if (seatNumbers.isEmpty()) {
                seatNumbers = extractSeatNumbers(reservation);
            }
            UUID showId = reservation.getShow().getShowId();
            reservation.setStatus(ReservationStatus.EXPIRED);
            reservation.setExpiredAt(now);
            reservation.setReleaseReason("Seat reservation TTL expired");
            seatReservationRepository.saveAndFlush(reservation);

            SeatsExpiredEvent expiredEvent = new SeatsExpiredEvent(
                    reservation.getBookingId(),
                    showId,
                    seatNumbers,
                    now
            );
            outboxWriter.enqueue(
                    "SeatReservation",
                    reservation.getBookingId().toString(),
                    "SeatsExpiredEvent",
                    KafkaTopics.SEATS_EXPIRED,
                    reservation.getBookingId().toString(),
                    expiredEvent
            );
            results.add(new ExpiredReservationResult(reservation.getBookingId(), showId, seatNumbers));
        }
        return results;
    }

    @Transactional(readOnly = true)
    public boolean isEventProcessed(UUID eventId) {
        return processedEventRepository.existsById(eventId);
    }

    @Transactional(readOnly = true)
    public java.util.Set<String> findActiveReservedSeats(UUID bookingId) {
        if (bookingId == null) {
            return java.util.Set.of();
        }
        return seatReservationRepository.findWithItemsByBookingId(bookingId)
                .filter(res -> res.getStatus() == ReservationStatus.RESERVED)
                .map(res -> java.util.Set.copyOf(extractSeatNumbers(res)))
                .orElseGet(java.util.Set::of);
    }

    private void validateShowAndAuthoritativeSeatAvailability(UUID showId, List<String> sortedSeats, UUID bookingId) {
        ShowInventory show = showInventoryRepository.findById(showId)
                .orElseThrow(() -> new ResourceNotFoundException("Show inventory not found: " + showId));
        if (show.getStatus() != ShowInventoryStatus.ACTIVE) {
            throw new ConflictException("SHOW_CANCELLED", "Cannot reserve seats for a cancelled show");
        }

        List<ShowSeat> seats = showSeatRepository.findAllByShowShowIdAndSeatNumberInOrderBySeatNumberAsc(showId, sortedSeats);
        if (seats.size() != sortedSeats.size()) {
            throw new BadRequestException("INVALID_SEAT", "One or more requested seats do not exist in show " + showId);
        }

        List<String> conflicting = new ArrayList<>();
        for (ShowSeat seat : seats) {
            if (seat.getStatus() != SeatStatus.AVAILABLE
                    && !(seat.getStatus() == SeatStatus.LOCKED && bookingId.equals(seat.getLockedByBookingId()))) {
                conflicting.add(seat.getSeatNumber());
            }
        }
        if (!conflicting.isEmpty()) {
            throw new SeatsUnavailableException(
                    "Requested seats are not available: " + String.join(", ", conflicting),
                    conflicting
            );
        }
    }

    private SeatReservation lockSeatsAndSaveReservation(
            UUID bookingId,
            UUID showId,
            List<String> sortedSeats,
            String idempotencyKey,
            String requestHash,
            Instant expiresAt
    ) {
        ShowInventory show = showInventoryRepository.findById(showId)
                .orElseThrow(() -> new ResourceNotFoundException("Show inventory not found: " + showId));
        if (show.getStatus() != ShowInventoryStatus.ACTIVE) {
            throw new ConflictException("SHOW_CANCELLED", "Cannot reserve seats for a cancelled show");
        }

        List<ShowSeat> seats = showSeatRepository.findAllForUpdateByShowAndSeatNumbers(showId, sortedSeats);
        if (seats.size() != sortedSeats.size()) {
            throw new BadRequestException("INVALID_SEAT", "One or more requested seats do not exist in show " + showId);
        }

        List<String> conflicting = new ArrayList<>();
        for (ShowSeat seat : seats) {
            if (seat.getStatus() != SeatStatus.AVAILABLE) {
                conflicting.add(seat.getSeatNumber());
            }
        }
        if (!conflicting.isEmpty()) {
            throw new SeatsUnavailableException(
                    "Seats are no longer available: " + String.join(", ", conflicting),
                    conflicting
            );
        }

        SeatReservation reservation = SeatReservation.builder()
                .bookingId(bookingId)
                .show(show)
                .idempotencyKey(idempotencyKey)
                .requestHash(requestHash)
                .status(ReservationStatus.RESERVED)
                .seatCount(seats.size())
                .expiresAt(expiresAt.truncatedTo(ChronoUnit.MILLIS))
                .build();
        for (ShowSeat seat : seats) {
            reservation.addItem(seat);
        }
        SeatReservation saved = seatReservationRepository.saveAndFlush(reservation);

        for (ShowSeat seat : seats) {
            seat.setStatus(SeatStatus.LOCKED);
            seat.setActiveReservation(saved);
            seat.setLockedByBookingId(bookingId);
            seat.setLockExpiresAt(saved.getExpiresAt());
            seat.setBookedAt(null);
        }
        showSeatRepository.saveAllAndFlush(seats);
        return saved;
    }

    private List<String> unlockSeatsForReservation(SeatReservation reservation, UUID bookingId) {
        List<ShowSeat> seats = showSeatRepository.findAllForUpdateByActiveReservationId(reservation.getId());
        List<String> unlockedSeatNumbers = new ArrayList<>(seats.size());
        for (ShowSeat seat : seats) {
            if (seat.getStatus() == SeatStatus.LOCKED && bookingId.equals(seat.getLockedByBookingId())) {
                seat.setStatus(SeatStatus.AVAILABLE);
                seat.setActiveReservation(null);
                seat.setLockedByBookingId(null);
                seat.setLockExpiresAt(null);
                seat.setBookedAt(null);
                unlockedSeatNumbers.add(seat.getSeatNumber());
            }
        }
        if (!seats.isEmpty()) {
            showSeatRepository.saveAllAndFlush(seats);
        }
        return unlockedSeatNumbers;
    }

    private SeatReservationService.ReserveOutcome validateExistingReservationReplay(
            SeatReservation existing,
            UUID showId,
            String idempotencyKey,
            String requestHash
    ) {
        if (!existing.getShow().getShowId().equals(showId)
                || (existing.getRequestHash() != null && !existing.getRequestHash().equals(requestHash))) {
            throw new ConflictException(
                    "RESERVATION_CONFLICT",
                    "Booking ID is already associated with a different seat reservation"
            );
        }
        if (idempotencyKey != null
                && existing.getIdempotencyKey() != null
                && !existing.getIdempotencyKey().equals(idempotencyKey)) {
            throw new ConflictException(
                    "IDEMPOTENCY_KEY_REUSED",
                    "Reservation exists for this booking with a different Idempotency-Key"
            );
        }
        if (existing.getStatus() != ReservationStatus.RESERVED) {
            throw new ConflictException(
                    "RESERVATION_STATE_CONFLICT",
                    "Reservation is already in state: " + existing.getStatus()
            );
        }
        return new SeatReservationService.ReserveOutcome(
                toResponse(existing, extractSeatNumbers(existing)),
                true
        );
    }

    private SeatReservationResponse toResponse(SeatReservation reservation, List<String> seatNumbers) {
        return new SeatReservationResponse(
                reservation.getBookingId(),
                reservation.getShow().getShowId(),
                reservation.getStatus().name(),
                seatNumbers,
                reservation.getExpiresAt()
        );
    }

    private List<String> extractSeatNumbers(SeatReservation reservation) {
        return reservation.getItems().stream()
                .map(SeatReservationItem::getSeatNumber)
                .sorted()
                .toList();
    }

    private Instant currentMillis() {
        return Instant.now().truncatedTo(ChronoUnit.MILLIS);
    }

    private String truncateReason(String raw, String fallback) {
        String effective = (raw == null || raw.isBlank()) ? fallback : raw.trim();
        return effective.length() > MAX_REASON_LENGTH ? effective.substring(0, MAX_REASON_LENGTH) : effective;
    }
}
