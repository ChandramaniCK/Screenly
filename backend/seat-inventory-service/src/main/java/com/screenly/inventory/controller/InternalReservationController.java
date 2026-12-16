package com.screenly.inventory.controller;

import com.screenly.common.dto.ApiResponse;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.inventory.dto.request.ConfirmReservationRequest;
import com.screenly.inventory.dto.request.CreateReservationRequest;
import com.screenly.inventory.dto.request.ReleaseReservationRequest;
import com.screenly.inventory.dto.response.SeatReservationResponse;
import com.screenly.inventory.service.SeatReservationService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * Internal service-to-service endpoints (ROLE_INTERNAL_SERVICE only) managing temporary seat locks,
 * reservation status queries, confirmation transitions, and idempotent releases.
 */
@RestController
@RequestMapping("/api/inventory/reservations")
@RequiredArgsConstructor
public class InternalReservationController {

    private final SeatReservationService seatReservationService;

    @PostMapping
    public ResponseEntity<ApiResponse<SeatReservationResponse>> reserveSeats(
            @Valid @RequestBody CreateReservationRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        SeatReservationService.ReserveOutcome outcome =
                seatReservationService.reserveSeats(request, idempotencyKey, correlationId);
        if (outcome.replayed()) {
            return ResponseEntity.ok(ApiResponse.ok(outcome.reservation(), "Existing reservation returned", correlationId));
        }
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.ok(outcome.reservation(), "Seats reserved", correlationId));
    }

    @GetMapping("/{bookingId}")
    public ResponseEntity<ApiResponse<SeatReservationResponse>> getReservationStatus(
            @PathVariable UUID bookingId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        SeatReservationResponse response = seatReservationService.getReservationStatus(bookingId);
        return ResponseEntity.ok(ApiResponse.ok(response, "Reservation status retrieved", correlationId));
    }

    @PostMapping("/{bookingId}/confirm")
    public ResponseEntity<ApiResponse<SeatReservationResponse>> confirmReservation(
            @PathVariable UUID bookingId,
            @Valid @RequestBody(required = false) ConfirmReservationRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        String txRef = request != null ? request.transactionReference() : null;
        SeatReservationResponse response =
                seatReservationService.confirmReservation(bookingId, txRef, correlationId);
        return ResponseEntity.ok(ApiResponse.ok(response, "Reservation confirmed", correlationId));
    }

    @PostMapping("/{bookingId}/release")
    public ResponseEntity<ApiResponse<SeatReservationResponse>> releaseReservation(
            @PathVariable UUID bookingId,
            @Valid @RequestBody(required = false) ReleaseReservationRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        String reason = request != null ? request.reason() : null;
        SeatReservationResponse response =
                seatReservationService.releaseReservation(bookingId, reason, correlationId);
        return ResponseEntity.ok(ApiResponse.ok(response, "Reservation released", correlationId));
    }
}
