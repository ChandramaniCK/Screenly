package com.screenly.catalog.service;

import com.screenly.catalog.dto.request.CreateCityRequest;
import com.screenly.catalog.dto.request.CreateEventRequest;
import com.screenly.catalog.dto.request.CreateScreenRequest;
import com.screenly.catalog.dto.request.CreateShowRequest;
import com.screenly.catalog.dto.request.CreateVenueRequest;
import com.screenly.catalog.dto.request.UpdateEventRequest;
import com.screenly.catalog.dto.response.CityResponse;
import com.screenly.catalog.dto.response.EventResponse;
import com.screenly.catalog.dto.response.ScreenResponse;
import com.screenly.catalog.dto.response.ShowResponse;
import com.screenly.catalog.dto.response.VenueResponse;
import com.screenly.catalog.entity.EventCategory;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

public interface CatalogService {

    List<CityResponse> listActiveCities();

    CityResponse createCity(CreateCityRequest request);

    List<VenueResponse> listVenues(String city);

    VenueResponse createVenue(CreateVenueRequest request);

    List<ScreenResponse> listScreensByVenue(UUID venueId);

    ScreenResponse createScreen(CreateScreenRequest request);

    List<EventResponse> searchEvents(String city, EventCategory category, LocalDate date, String query);

    EventResponse getEventById(UUID eventId);

    EventResponse createEvent(CreateEventRequest request);

    EventResponse updateEvent(UUID eventId, UpdateEventRequest request);

    void archiveEvent(UUID eventId);

    List<ShowResponse> listShowsForEvent(UUID eventId, String city, LocalDate date);

    ShowResponse getShowById(UUID showId);

    ShowResponse createShow(CreateShowRequest request, String correlationId);
}
