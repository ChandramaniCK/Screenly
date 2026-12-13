package com.screenly.catalog.controller;
import com.screenly.catalog.dto.request.CreateCityRequest;
import com.screenly.catalog.dto.request.CreateEventRequest;
import com.screenly.catalog.dto.request.CreateScreenRequest;
import com.screenly.catalog.dto.request.CreateShowRequest;
import com.screenly.catalog.dto.request.CreateVenueRequest;
import com.screenly.catalog.dto.request.UpdateCityRequest;
import com.screenly.catalog.dto.request.UpdateEventRequest;
import com.screenly.catalog.dto.request.UpdateScreenRequest;
import com.screenly.catalog.dto.request.UpdateSeatTemplatesRequest;
import com.screenly.catalog.dto.request.UpdateShowRequest;
import com.screenly.catalog.dto.request.UpdateVenueRequest;
import com.screenly.catalog.dto.response.CityResponse;
import com.screenly.catalog.dto.response.EventResponse;
import com.screenly.catalog.dto.response.ScreenResponse;
import com.screenly.catalog.dto.response.SeatTemplateResponse;
import com.screenly.catalog.dto.response.ShowResponse;
import com.screenly.catalog.dto.response.VenueResponse;
import com.screenly.catalog.service.CatalogService;
import com.screenly.common.dto.ApiResponse;
import com.screenly.common.security.SecurityHeaders;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.GetMapping;

import java.util.List;
import java.util.UUID;

/**
 * Administrator endpoints for managing Screenly catalog entities and schedules.
 */
@RestController
@RequestMapping("/api/admin/catalog")
@PreAuthorize("hasRole('ADMIN')")
@RequiredArgsConstructor
public class AdminCatalogController {

    private final CatalogService catalogService;

    @GetMapping("/cities")
    public ResponseEntity<ApiResponse<List<CityResponse>>> listCities(
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.listActiveCities(),
                "Cities retrieved successfully",
                correlationId
        ));
    }

    @PostMapping("/cities")
    public ResponseEntity<ApiResponse<CityResponse>> createCity(
            @Valid @RequestBody CreateCityRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.ok(catalogService.createCity(request), "City created successfully", correlationId));
    }

    @PutMapping("/cities/{cityId}")
    public ResponseEntity<ApiResponse<CityResponse>> updateCity(
            @PathVariable UUID cityId,
            @Valid @RequestBody UpdateCityRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.updateCity(cityId, request),
                "City updated successfully",
                correlationId
        ));
    }

    @DeleteMapping("/cities/{cityId}")
    public ResponseEntity<ApiResponse<Void>> deleteCity(
            @PathVariable UUID cityId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        catalogService.deleteCity(cityId);
        return ResponseEntity.ok(ApiResponse.ok(null, "City removed successfully", correlationId));
    }

    @PostMapping("/venues")
    public ResponseEntity<ApiResponse<VenueResponse>> createVenue(
            @Valid @RequestBody CreateVenueRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.ok(catalogService.createVenue(request), "Venue created successfully", correlationId));
    }

    @PutMapping("/venues/{venueId}")
    public ResponseEntity<ApiResponse<VenueResponse>> updateVenue(
            @PathVariable UUID venueId,
            @Valid @RequestBody UpdateVenueRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.updateVenue(venueId, request),
                "Venue updated successfully",
                correlationId
        ));
    }

    @PostMapping("/screens")
    public ResponseEntity<ApiResponse<ScreenResponse>> createScreen(
            @Valid @RequestBody CreateScreenRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.ok(catalogService.createScreen(request), "Screen created successfully", correlationId));
    }

    @PutMapping("/screens/{screenId}")
    public ResponseEntity<ApiResponse<ScreenResponse>> updateScreen(
            @PathVariable UUID screenId,
            @Valid @RequestBody UpdateScreenRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.updateScreen(screenId, request),
                "Screen updated successfully",
                correlationId
        ));
    }

    @PutMapping("/screens/{screenId}/seats")
    public ResponseEntity<ApiResponse<List<SeatTemplateResponse>>> updateSeatTemplates(
            @PathVariable UUID screenId,
            @Valid @RequestBody UpdateSeatTemplatesRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.updateSeatTemplates(screenId, request),
                "Seat templates updated successfully",
                correlationId
        ));
    }

    @PostMapping("/events")
    public ResponseEntity<ApiResponse<EventResponse>> createEvent(
            @Valid @RequestBody CreateEventRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.ok(catalogService.createEvent(request), "Event created successfully", correlationId));
    }

    @PutMapping("/events/{eventId}")
    public ResponseEntity<ApiResponse<EventResponse>> updateEvent(
            @PathVariable UUID eventId,
            @Valid @RequestBody UpdateEventRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.updateEvent(eventId, request),
                "Event updated successfully",
                correlationId
        ));
    }

    @DeleteMapping("/events/{eventId}")
    public ResponseEntity<ApiResponse<Void>> archiveEvent(
            @PathVariable UUID eventId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        catalogService.archiveEvent(eventId);
        return ResponseEntity.ok(ApiResponse.ok(null, "Event archived successfully", correlationId));
    }

    @PostMapping("/shows")
    public ResponseEntity<ApiResponse<ShowResponse>> createShow(
            @Valid @RequestBody CreateShowRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.ok(
                        catalogService.createShow(request, correlationId),
                        "Show scheduled successfully",
                        correlationId
                ));
    }

    @PutMapping("/shows/{showId}")
    public ResponseEntity<ApiResponse<ShowResponse>> updateShow(
            @PathVariable UUID showId,
            @Valid @RequestBody UpdateShowRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.updateShow(showId, request),
                "Show updated successfully",
                correlationId
        ));
    }
}
