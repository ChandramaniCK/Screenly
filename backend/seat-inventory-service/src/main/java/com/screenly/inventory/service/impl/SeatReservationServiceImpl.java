package com.screenly.inventory.service.impl;

import com.screenly.common.event.EventEnvelope;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.inventory.dto.request.CreateReservationRequest;
import com.screenly.inventory.dto.response.SeatReservationResponse;
import com.screenly.inventory.event.SeatReservationRequestedPayload;
import com.screenly.inventory.exception.SeatsUnavailableException;
import com.screenly.inventory.service.SeatReservationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class SeatReservationServiceImpl implements SeatReservationService {

    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;

    private final SeatReservationTransactionService transactionService;
    private final RedisSeatLockService redisSeatLockService;

    @Value("${screenly.inventory.default-ttl-seconds:300}")
    private int defaultTtlSeconds = 300;

    @Value("${screenly.inventory.max-ttl-seconds:900}")
    private int maxTtlSeconds = 900;

    @Value("${screenly.inventory.pre-commit-ttl-seconds:15}")
    private int preCommitTtlSeconds = 15;

    @Override
    public ReserveOutcome reserveSeats(CreateReservationRequest request, String rawIdempotencyKey, String correlationId) {
        if (request == null || request.bookingId() == null || request.showId() == null) {
            throw new BadRequestException("INVALID_RESERVATION_REQUEST", "bookingId and showId are required");
        }
        List<String> sortedSeats = normalizeAndValidateSeats(request.seatNumbers());
        String idempotencyKey = normalizeIdempotencyKey(rawIdempotencyKey);
        int ttlSeconds = resolveTtlSeconds(request.ttlSeconds());
        String requestHash = computeRequestHash(request.showId(), sortedSeats);

        SeatReservationTransactionService.ReservePrecheckResult precheck = transactionService.precheckSyncReservation(
                request.bookingId(),
                request.showId(),
                sortedSeats,
                idempotencyKey,
                requestHash
        );
        if (precheck.isReplay()) {
            return precheck.replayOutcome();
        }

        int acquireTtlSeconds = resolveAcquireTtlSeconds(ttlSeconds);
        acquireRedisLocksWithStaleReconciliation(request.showId(), sortedSeats, request.bookingId(), acquireTtlSeconds);

        try {
            ReserveOutcome outcome = transactionService.persistSyncReservationInDb(
                    request.bookingId(),
                    request.showId(),
                    sortedSeats,
                    idempotencyKey,
                    requestHash,
                    ttlSeconds
            );
            if (!outcome.replayed() && ttlSeconds > acquireTtlSeconds) {
                redisSeatLockService.extendLocksTtlIfOwned(request.showId(), sortedSeats, request.bookingId(), ttlSeconds);
            }
            return outcome;
        } catch (DataIntegrityViolationException ex) {
            try {
                SeatReservationTransactionService.ReservePrecheckResult raceReplay =
                        tryResolveConcurrentReplay(request.bookingId(), request.showId(), sortedSeats, idempotencyKey, requestHash);
                if (raceReplay != null && raceReplay.isReplay()) {
                    return raceReplay.replayOutcome();
                }
            } catch (ConflictException replayConflict) {
                releaseLocksOutsideActiveReservation(request.showId(), sortedSeats, request.bookingId());
                throw replayConflict;
            } catch (RuntimeException replayFailure) {
                releaseLocksOutsideActiveReservation(request.showId(), sortedSeats, request.bookingId());
                throw new ConflictException(
                        "IDEMPOTENCY_KEY_REUSED",
                        "Reservation conflicts with an existing booking or Idempotency-Key"
                );
            }
            releaseLocksOutsideActiveReservation(request.showId(), sortedSeats, request.bookingId());
            throw new ConflictException(
                    "IDEMPOTENCY_KEY_REUSED",
                    "Reservation conflicts with an existing booking or Idempotency-Key"
            );
        } catch (ConflictException ex) {
            if ("SEATS_UNAVAILABLE".equals(ex.getErrorCode())) {
                try {
                    SeatReservationTransactionService.ReservePrecheckResult raceReplay =
                            tryResolveConcurrentReplay(request.bookingId(), request.showId(), sortedSeats, idempotencyKey, requestHash);
                    if (raceReplay != null && raceReplay.isReplay()) {
                        return raceReplay.replayOutcome();
                    }
                } catch (ConflictException replayConflict) {
                    releaseLocksOutsideActiveReservation(request.showId(), sortedSeats, request.bookingId());
                    throw replayConflict;
                }
            }
            releaseLocksOutsideActiveReservation(request.showId(), sortedSeats, request.bookingId());
            throw ex;
        } catch (RuntimeException ex) {
            releaseLocksOutsideActiveReservation(request.showId(), sortedSeats, request.bookingId());
            throw ex;
        }
    }

    @Override
    public void reserveSeatsFromEvent(EventEnvelope<SeatReservationRequestedPayload> envelope) {
        if (envelope == null || envelope.eventId() == null || envelope.payload() == null) {
            throw new IllegalArgumentException("SeatReservationRequestedEvent envelope is missing eventId or payload");
        }
        SeatReservationRequestedPayload payload = envelope.payload();
        if (payload.bookingId() == null
                || payload.showId() == null
                || payload.seatNumbers() == null
                || payload.seatNumbers().isEmpty()
                || payload.expiresAt() == null) {
            throw new IllegalArgumentException("SeatReservationRequestedEvent is missing required fields");
        }

        if (transactionService.isEventProcessed(envelope.eventId())) {
            log.debug("Skipping already processed SeatReservationRequestedEvent {} for booking {}",
                    envelope.eventId(), payload.bookingId());
            return;
        }

        List<String> sortedSeats;
        try {
            sortedSeats = normalizeAndValidateSeats(payload.seatNumbers());
        } catch (BadRequestException ex) {
            transactionService.recordAsyncReservationFailure(
                    envelope,
                    payload.seatNumbers(),
                    List.of(),
                    ex.getMessage()
            );
            return;
        }

        Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        if (!payload.expiresAt().isAfter(now)) {
            transactionService.recordAsyncReservationFailure(
                    envelope,
                    sortedSeats,
                    List.of(),
                    "Reservation window expired before seats could be locked"
            );
            return;
        }

        long remainingSeconds = Duration.between(now, payload.expiresAt()).toSeconds();
        int ttlSeconds = (int) Math.min(Math.max(remainingSeconds, 1L), Math.max(maxTtlSeconds, 60));
        String requestHash = computeRequestHash(payload.showId(), sortedSeats);

        try {
            SeatReservationTransactionService.ReservePrecheckResult precheck = transactionService.precheckSyncReservation(
                    payload.bookingId(),
                    payload.showId(),
                    sortedSeats,
                    null,
                    requestHash
            );
            int acquireTtlSeconds = resolveAcquireTtlSeconds(ttlSeconds);
            if (!precheck.isReplay()) {
                acquireRedisLocksWithStaleReconciliation(payload.showId(), sortedSeats, payload.bookingId(), acquireTtlSeconds);
            }

            try {
                transactionService.persistAsyncReservationInDb(
                        envelope,
                        sortedSeats,
                        requestHash,
                        payload.expiresAt()
                );
                if (!precheck.isReplay() && ttlSeconds > acquireTtlSeconds) {
                    redisSeatLockService.extendLocksTtlIfOwned(payload.showId(), sortedSeats, payload.bookingId(), ttlSeconds);
                }
            } catch (RuntimeException ex) {
                if (!precheck.isReplay()) {
                    releaseLocksOutsideActiveReservation(payload.showId(), sortedSeats, payload.bookingId());
                }
                throw ex;
            }
        } catch (SeatsUnavailableException ex) {
            releaseLocksOutsideActiveReservation(payload.showId(), sortedSeats, payload.bookingId());
            transactionService.recordAsyncReservationFailure(
                    envelope,
                    sortedSeats,
                    ex.getConflictingSeats(),
                    ex.getMessage()
            );
        } catch (ConflictException | ResourceNotFoundException | BadRequestException ex) {
            releaseLocksOutsideActiveReservation(payload.showId(), sortedSeats, payload.bookingId());
            transactionService.recordAsyncReservationFailure(
                    envelope,
                    sortedSeats,
                    List.of(),
                    ex.getMessage()
            );
        }
    }

    @Override
    public SeatReservationResponse getReservationStatus(UUID bookingId) {
        if (bookingId == null) {
            throw new BadRequestException("INVALID_BOOKING_ID", "bookingId is required");
        }
        return transactionService.getReservationStatus(bookingId);
    }

    @Override
    public SeatReservationResponse confirmReservation(UUID bookingId, String transactionReference, String correlationId) {
        if (bookingId == null) {
            throw new BadRequestException("INVALID_BOOKING_ID", "bookingId is required");
        }
        SeatReservationTransactionService.ConfirmTxResult result =
                transactionService.confirmReservationInDb(bookingId, transactionReference);
        // Clean up transient Redis locks immediately outside transaction once PostgreSQL confirms seats BOOKED.
        redisSeatLockService.releaseLocksIfOwned(result.showId(), result.seatNumbers(), bookingId);
        return result.response();
    }

    @Override
    public SeatReservationResponse releaseReservation(UUID bookingId, String reason, String correlationId) {
        if (bookingId == null) {
            throw new BadRequestException("INVALID_BOOKING_ID", "bookingId is required");
        }
        SeatReservationTransactionService.ReleaseTxResult result =
                transactionService.releaseReservationInDb(bookingId, reason);
        redisSeatLockService.releaseLocksIfOwned(result.showId(), result.seatNumbers(), bookingId);
        return result.response();
    }

    private void acquireRedisLocksWithStaleReconciliation(
            UUID showId,
            List<String> sortedSeats,
            UUID bookingId,
            int ttlSeconds
    ) {
        RedisSeatLockService.LockAcquisitionResult lockResult =
                redisSeatLockService.tryAcquireLocks(showId, sortedSeats, bookingId, ttlSeconds);
        if (lockResult.acquired()) {
            return;
        }

        Map<String, UUID> staleOwners =
                transactionService.findProvablyStaleRedisLocks(showId, lockResult.conflictOwners());
        if (!staleOwners.isEmpty()) {
            for (Map.Entry<String, UUID> stale : staleOwners.entrySet()) {
                redisSeatLockService.releaseLocksIfOwned(showId, List.of(stale.getKey()), stale.getValue());
            }
            RedisSeatLockService.LockAcquisitionResult retryResult =
                    redisSeatLockService.tryAcquireLocks(showId, sortedSeats, bookingId, ttlSeconds);
            if (retryResult.acquired()) {
                return;
            }
            throw new SeatsUnavailableException(
                    "Requested seats are currently locked: " + String.join(", ", retryResult.conflictingSeats()),
                    retryResult.conflictingSeats()
            );
        }

        throw new SeatsUnavailableException(
                "Requested seats are currently locked: " + String.join(", ", lockResult.conflictingSeats()),
                lockResult.conflictingSeats()
        );
    }

    private void releaseLocksOutsideActiveReservation(UUID showId, List<String> attemptedSeats, UUID bookingId) {
        if (attemptedSeats == null || attemptedSeats.isEmpty()) {
            return;
        }
        Set<String> activeBookingSeats = transactionService.findActiveReservedSeats(bookingId);
        List<String> nonPersistedSeats = attemptedSeats.stream()
                .filter(seat -> !activeBookingSeats.contains(seat))
                .toList();
        if (!nonPersistedSeats.isEmpty()) {
            redisSeatLockService.releaseLocksIfOwned(showId, nonPersistedSeats, bookingId);
        }
    }

    private int resolveAcquireTtlSeconds(int fullTtlSeconds) {
        return Math.min(fullTtlSeconds, Math.max(preCommitTtlSeconds, 1));
    }

    private SeatReservationTransactionService.ReservePrecheckResult tryResolveConcurrentReplay(
            UUID bookingId,
            UUID showId,
            List<String> sortedSeats,
            String idempotencyKey,
            String requestHash
    ) {
        try {
            return transactionService.precheckSyncReservation(bookingId, showId, sortedSeats, idempotencyKey, requestHash);
        } catch (ConflictException ex) {
            throw ex;
        } catch (RuntimeException ignored) {
            return null;
        }
    }

    private List<String> normalizeAndValidateSeats(List<String> rawSeats) {
        if (rawSeats == null || rawSeats.isEmpty()) {
            throw new BadRequestException("INVALID_SEAT_REQUEST", "At least one seat number is required");
        }
        Set<String> unique = new LinkedHashSet<>();
        for (String seat : rawSeats) {
            if (seat == null || seat.isBlank()) {
                throw new BadRequestException("INVALID_SEAT_REQUEST", "Seat numbers must not be blank");
            }
            String normalized = seat.trim().toUpperCase(Locale.ROOT);
            if (normalized.length() > 16) {
                throw new BadRequestException("INVALID_SEAT_REQUEST", "Seat number exceeds 16 characters");
            }
            if (!unique.add(normalized)) {
                throw new BadRequestException("DUPLICATE_SEAT", "Duplicate seat selected: " + normalized);
            }
        }
        List<String> sorted = new ArrayList<>(unique);
        Collections.sort(sorted);
        return List.copyOf(sorted);
    }

    private String normalizeIdempotencyKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            return null;
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
            throw new BadRequestException(
                    "INVALID_IDEMPOTENCY_KEY",
                    "Idempotency-Key header must not exceed 128 characters"
            );
        }
        return trimmed;
    }

    private int resolveTtlSeconds(Integer requestedTtlSeconds) {
        if (requestedTtlSeconds == null) {
            return defaultTtlSeconds;
        }
        if (requestedTtlSeconds <= 0 || requestedTtlSeconds > maxTtlSeconds) {
            throw new BadRequestException(
                    "INVALID_TTL",
                    "ttlSeconds must be between 1 and " + maxTtlSeconds
            );
        }
        return requestedTtlSeconds;
    }

    private String computeRequestHash(UUID showId, List<String> sortedSeats) {
        String canonical = showId + "|" + String.join(",", sortedSeats);
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }
}
