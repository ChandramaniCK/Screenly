package com.screenly.inventory.controller;

import com.screenly.common.dto.ApiResponse;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.inventory.dto.response.ShowSeatAvailabilityResponse;
import com.screenly.inventory.service.InventoryQueryService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * Public read-only endpoints exposing materialized show seat availability.
 */
@RestController
@RequestMapping("/api/inventory/shows")
@RequiredArgsConstructor
public class PublicInventoryController {

    private final InventoryQueryService inventoryQueryService;

    @GetMapping("/{showId}/seats")
    public ResponseEntity<ApiResponse<ShowSeatAvailabilityResponse>> getShowSeatAvailability(
            @PathVariable UUID showId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        ShowSeatAvailabilityResponse availability = inventoryQueryService.getShowSeatAvailability(showId);
        return ResponseEntity.ok(ApiResponse.ok(availability, "Show seat availability retrieved", correlationId));
    }
}
