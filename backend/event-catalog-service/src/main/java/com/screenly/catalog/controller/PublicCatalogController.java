package com.screenly.catalog.controller;

import com.screenly.catalog.dto.response.CityResponse;
import com.screenly.catalog.dto.response.EventResponse;
import com.screenly.catalog.dto.response.ScreenResponse;
import com.screenly.catalog.dto.response.SeatTemplateResponse;
import com.screenly.catalog.dto.response.ShowResponse;
import com.screenly.catalog.dto.response.VenueResponse;
import com.screenly.catalog.entity.EventCategory;
import com.screenly.catalog.service.CatalogService;
import com.screenly.common.dto.ApiResponse;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.security.SecurityHeaders;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

/**
 * Public read endpoints for browsing cities, venues, screens, events, and scheduled shows.
 */
@RestController
@RequestMapping("/api/catalog")
@RequiredArgsConstructor
public class PublicCatalogController {

    private final CatalogService catalogService;

    @GetMapping("/cities")
    public ResponseEntity<ApiResponse<List<CityResponse>>> listCities(
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.listActiveCities(),
                "Cities fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/venues")
    public ResponseEntity<ApiResponse<List<VenueResponse>>> listVenues(
            @RequestParam(required = false) String city,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.listVenues(city),
                "Venues fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/venues/{venueId}/screens")
    public ResponseEntity<ApiResponse<List<ScreenResponse>>> listScreens(
            @PathVariable UUID venueId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.listScreensByVenue(venueId),
                "Screens fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/screens/{screenId}/seats")
    public ResponseEntity<ApiResponse<List<SeatTemplateResponse>>> getScreenSeats(
            @PathVariable UUID screenId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.getSeatTemplates(screenId),
                "Screen seat layout fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/events")
    public ResponseEntity<ApiResponse<PageResponse<EventResponse>>> searchEvents(
            @RequestParam(required = false) String city,
            @RequestParam(required = false) EventCategory category,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date,
            @RequestParam(required = false) String q,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size,
            @RequestParam(defaultValue = "createdAt") String sortBy,
            @RequestParam(defaultValue = "desc") String sortDir,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.searchEvents(city, category, date, q, page, size, sortBy, sortDir),
                "Events fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/events/{eventId}")
    public ResponseEntity<ApiResponse<EventResponse>> getEvent(
            @PathVariable UUID eventId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.getEventById(eventId),
                "Event fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/events/{eventId}/shows")
    public ResponseEntity<ApiResponse<List<ShowResponse>>> listShowsForEvent(
            @PathVariable UUID eventId,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date,
            @RequestParam(required = false) UUID venueId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.listShowsForEvent(eventId, city, date, venueId),
                "Shows fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/shows")
    public ResponseEntity<ApiResponse<List<ShowResponse>>> listShows(
            @RequestParam(required = false) String city,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) LocalDate date,
            @RequestParam(required = false) UUID venueId,
            @RequestParam(required = false) UUID eventId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.listShows(city, date, venueId, eventId),
                "Shows fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/shows/{showId}")
    public ResponseEntity<ApiResponse<ShowResponse>> getShow(
            @PathVariable UUID showId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String correlationId
    ) {
        return ResponseEntity.ok(ApiResponse.ok(
                catalogService.getShowById(showId),
                "Show fetched successfully",
                correlationId
        ));
    }
}
