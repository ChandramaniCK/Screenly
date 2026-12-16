package com.screenly.inventory.service;

import com.screenly.common.event.EventEnvelope;
import com.screenly.inventory.dto.request.CreateReservationRequest;
import com.screenly.inventory.dto.response.SeatReservationResponse;
import com.screenly.inventory.event.SeatReservationRequestedPayload;

import java.util.UUID;

public interface SeatReservationService {

    record ReserveOutcome(SeatReservationResponse reservation, boolean replayed) {
    }

    ReserveOutcome reserveSeats(CreateReservationRequest request, String idempotencyKey, String correlationId);

    void reserveSeatsFromEvent(EventEnvelope<SeatReservationRequestedPayload> envelope);

    SeatReservationResponse getReservationStatus(UUID bookingId);

    SeatReservationResponse confirmReservation(UUID bookingId, String transactionReference, String correlationId);

    SeatReservationResponse releaseReservation(UUID bookingId, String reason, String correlationId);
}
