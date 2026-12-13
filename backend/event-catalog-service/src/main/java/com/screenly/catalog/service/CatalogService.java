package com.screenly.catalog.service;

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
import com.screenly.catalog.entity.EventCategory;
import com.screenly.common.dto.PageResponse;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

public interface CatalogService {

    List<CityResponse> listActiveCities();

    CityResponse createCity(CreateCityRequest request);

    CityResponse updateCity(UUID cityId, UpdateCityRequest request);

    void deleteCity(UUID cityId);

    List<VenueResponse> listVenues(String city);

    VenueResponse createVenue(CreateVenueRequest request);

    VenueResponse updateVenue(UUID venueId, UpdateVenueRequest request);

    List<ScreenResponse> listScreensByVenue(UUID venueId);

    ScreenResponse createScreen(CreateScreenRequest request);

    ScreenResponse updateScreen(UUID screenId, UpdateScreenRequest request);

    List<SeatTemplateResponse> getSeatTemplates(UUID screenId);

    List<SeatTemplateResponse> updateSeatTemplates(UUID screenId, UpdateSeatTemplatesRequest request);

    PageResponse<EventResponse> searchEvents(
            String city,
            EventCategory category,
            LocalDate date,
            String query,
            int page,
            int size,
            String sortBy,
            String sortDir
    );

    EventResponse getEventById(UUID eventId);

    EventResponse createEvent(CreateEventRequest request);

    EventResponse updateEvent(UUID eventId, UpdateEventRequest request);

    void archiveEvent(UUID eventId);

    List<ShowResponse> listShowsForEvent(UUID eventId, String city, LocalDate date, UUID venueId);

    List<ShowResponse> listShows(String city, LocalDate date, UUID venueId, UUID eventId);

    ShowResponse getShowById(UUID showId);

    ShowResponse createShow(CreateShowRequest request, String correlationId);

    ShowResponse updateShow(UUID showId, UpdateShowRequest request);
}
