package com.screenly.inventory.client;

import java.math.BigDecimal;
import java.util.UUID;

public record CatalogSeatTemplateResponse(
        UUID id,
        UUID screenId,
        String seatNumber,
        String rowLabel,
        int columnNumber,
        String seatTier,
        BigDecimal defaultPrice
) {
}
