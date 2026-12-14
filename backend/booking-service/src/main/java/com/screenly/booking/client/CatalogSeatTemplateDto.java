package com.screenly.booking.client;

import java.math.BigDecimal;
import java.util.UUID;

public record CatalogSeatTemplateDto(
        UUID id,
        UUID screenId,
        String seatNumber,
        String rowLabel,
        int columnNumber,
        String seatTier,
        BigDecimal defaultPrice
) {
}
