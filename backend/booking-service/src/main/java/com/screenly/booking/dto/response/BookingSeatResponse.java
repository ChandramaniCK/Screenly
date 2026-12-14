package com.screenly.booking.dto.response;

import java.math.BigDecimal;
import java.util.UUID;

public record BookingSeatResponse(
        UUID id,
        String seatNumber,
        String seatTier,
        BigDecimal price
) {
}
