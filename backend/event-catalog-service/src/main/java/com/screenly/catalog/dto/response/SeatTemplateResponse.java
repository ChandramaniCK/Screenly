package com.screenly.catalog.dto.response;

import java.math.BigDecimal;
import java.util.UUID;

public record SeatTemplateResponse(
        UUID id,
        UUID screenId,
        String seatNumber,
        String rowLabel,
        int columnNumber,
        String seatTier,
        BigDecimal defaultPrice
) {
}
