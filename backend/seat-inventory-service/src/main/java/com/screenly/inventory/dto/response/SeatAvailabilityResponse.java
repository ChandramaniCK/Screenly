package com.screenly.inventory.dto.response;

import java.math.BigDecimal;
import java.util.UUID;

public record SeatAvailabilityResponse(
        UUID seatId,
        String seatNumber,
        String rowLabel,
        int columnNumber,
        String seatTier,
        BigDecimal price,
        String status
) {
}
