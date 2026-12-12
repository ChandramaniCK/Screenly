package com.screenly.catalog.service.impl;

import com.screenly.catalog.config.RedisCacheConfig;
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
import com.screenly.catalog.entity.City;
import com.screenly.catalog.entity.Event;
import com.screenly.catalog.entity.EventCategory;
import com.screenly.catalog.entity.EventStatus;
import com.screenly.catalog.entity.Screen;
import com.screenly.catalog.entity.ScreenSeatTemplate;
import com.screenly.catalog.entity.Show;
import com.screenly.catalog.entity.ShowStatus;
import com.screenly.catalog.entity.Venue;
import com.screenly.catalog.event.CatalogOutboxWriter;
import com.screenly.catalog.mapper.CatalogMapper;
import com.screenly.catalog.repository.CityRepository;
import com.screenly.catalog.repository.EventRepository;
import com.screenly.catalog.repository.ScreenRepository;
import com.screenly.catalog.repository.ScreenSeatTemplateRepository;
import com.screenly.catalog.repository.ShowRepository;
import com.screenly.catalog.repository.VenueRepository;
import com.screenly.catalog.service.CatalogService;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.ShowCreatedEvent;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ResourceNotFoundException;
import lombok.RequiredArgsConstructor;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.Caching;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class CatalogServiceImpl implements CatalogService {

    private final CityRepository cityRepository;
    private final VenueRepository venueRepository;
    private final ScreenRepository screenRepository;
    private final ScreenSeatTemplateRepository seatTemplateRepository;
    private final EventRepository eventRepository;
    private final ShowRepository showRepository;
    private final CatalogMapper catalogMapper;
    private final CatalogOutboxWriter outboxWriter;

    @Override
    @Cacheable(value = RedisCacheConfig.CACHE_CITIES)
    @Transactional(readOnly = true)
    public List<CityResponse> listActiveCities() {
        return cityRepository.findAllByActiveTrueOrderByNameAsc()
                .stream()
                .map(catalogMapper::toCityResponse)
                .toList();
    }

    @Override
    @CacheEvict(value = RedisCacheConfig.CACHE_CITIES, allEntries = true)
    @Transactional
    public CityResponse createCity(CreateCityRequest request) {
        String normalizedName = request.name().trim();
        if (cityRepository.existsByNameIgnoreCase(normalizedName)) {
            throw new ConflictException("CITY_EXISTS", "City already exists: " + normalizedName);
        }
        City city = City.builder()
                .name(normalizedName)
                .state(request.state().trim())
                .active(true)
                .build();
        return catalogMapper.toCityResponse(cityRepository.save(city));
    }

    @Override
    @Transactional(readOnly = true)
    public List<VenueResponse> listVenues(String city) {
        List<Venue> venues = (city != null && !city.isBlank())
                ? venueRepository.findAllByCityNameIgnoreCaseOrderByNameAsc(city.trim())
                : venueRepository.findAllByOrderByNameAsc();
        return venues.stream().map(catalogMapper::toVenueResponse).toList();
    }

    @Override
    @Transactional
    public VenueResponse createVenue(CreateVenueRequest request) {
        City city = cityRepository.findById(request.cityId())
                .orElseThrow(() -> new ResourceNotFoundException("City not found: " + request.cityId()));
        Venue venue = Venue.builder()
                .city(city)
                .name(request.name().trim())
                .address(request.address().trim())
                .build();
        return catalogMapper.toVenueResponse(venueRepository.save(venue));
    }

    @Override
    @Transactional(readOnly = true)
    public List<ScreenResponse> listScreensByVenue(UUID venueId) {
        return screenRepository.findAllByVenueIdOrderByNameAsc(venueId)
                .stream()
                .map(catalogMapper::toScreenResponse)
                .toList();
    }

    @Override
    @Transactional
    public ScreenResponse createScreen(CreateScreenRequest request) {
        Venue venue = venueRepository.findById(request.venueId())
                .orElseThrow(() -> new ResourceNotFoundException("Venue not found: " + request.venueId()));

        int totalSeats = request.rows() * request.seatsPerRow();
        Screen screen = screenRepository.save(Screen.builder()
                .venue(venue)
                .name(request.name().trim())
                .totalSeats(totalSeats)
                .build());

        List<ScreenSeatTemplate> templates = buildSeatTemplates(screen, request);
        seatTemplateRepository.saveAll(templates);

        return catalogMapper.toScreenResponse(screen);
    }

    @Override
    @Transactional(readOnly = true)
    public List<EventResponse> searchEvents(String city, EventCategory category, LocalDate date, String query) {
        Set<UUID> matchingShowEventIds = resolveShowEventFilter(city, date);
        String loweredQuery = (query != null && !query.isBlank()) ? query.trim().toLowerCase() : null;

        return eventRepository.findAllByStatusOrderByCreatedAtDesc(EventStatus.ACTIVE)
                .stream()
                .filter(e -> category == null || e.getCategory() == category)
                .filter(e -> matchingShowEventIds == null || matchingShowEventIds.contains(e.getId()))
                .filter(e -> loweredQuery == null
                        || e.getTitle().toLowerCase().contains(loweredQuery)
                        || e.getDescription().toLowerCase().contains(loweredQuery))
                .map(catalogMapper::toEventResponse)
                .toList();
    }

    @Override
    @Cacheable(value = RedisCacheConfig.CACHE_EVENT_DETAILS, key = "#eventId")
    @Transactional(readOnly = true)
    public EventResponse getEventById(UUID eventId) {
        Event event = eventRepository.findById(eventId)
                .orElseThrow(() -> new ResourceNotFoundException("Event not found: " + eventId));
        return catalogMapper.toEventResponse(event);
    }

    @Override
    @Transactional
    public EventResponse createEvent(CreateEventRequest request) {
        Event event = Event.builder()
                .title(request.title().trim())
                .category(request.category())
                .description(request.description().trim())
                .language(request.language().trim())
                .durationMinutes(request.durationMinutes())
                .ageRating(request.ageRating().trim())
                .posterUrl(request.posterUrl())
                .basePrice(request.basePrice().setScale(2, RoundingMode.HALF_UP))
                .status(EventStatus.ACTIVE)
                .build();
        return catalogMapper.toEventResponse(eventRepository.save(event));
    }

    @Override
    @Caching(evict = {
            @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_DETAILS, key = "#eventId"),
            @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_SHOWS, allEntries = true)
    })
    @Transactional
    public EventResponse updateEvent(UUID eventId, UpdateEventRequest request) {
        Event event = eventRepository.findById(eventId)
                .orElseThrow(() -> new ResourceNotFoundException("Event not found: " + eventId));

        event.setTitle(request.title().trim());
        event.setCategory(request.category());
        event.setDescription(request.description().trim());
        event.setLanguage(request.language().trim());
        event.setDurationMinutes(request.durationMinutes());
        event.setAgeRating(request.ageRating().trim());
        event.setPosterUrl(request.posterUrl());
        event.setBasePrice(request.basePrice().setScale(2, RoundingMode.HALF_UP));
        event.setStatus(request.status());

        return catalogMapper.toEventResponse(eventRepository.save(event));
    }

    @Override
    @Caching(evict = {
            @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_DETAILS, key = "#eventId"),
            @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_SHOWS, allEntries = true)
    })
    @Transactional
    public void archiveEvent(UUID eventId) {
        Event event = eventRepository.findById(eventId)
                .orElseThrow(() -> new ResourceNotFoundException("Event not found: " + eventId));
        event.setStatus(EventStatus.ARCHIVED);
        eventRepository.save(event);
    }

    @Override
    @Cacheable(
            value = RedisCacheConfig.CACHE_EVENT_SHOWS,
            key = "#eventId + ':' + (#city == null ? '' : #city.toLowerCase()) + ':' + (#date == null ? '' : #date)"
    )
    @Transactional(readOnly = true)
    public List<ShowResponse> listShowsForEvent(UUID eventId, String city, LocalDate date) {
        if (!eventRepository.existsById(eventId)) {
            throw new ResourceNotFoundException("Event not found: " + eventId);
        }
        return showRepository.findAllByEventIdAndStatusOrderByStartTimeAsc(eventId, ShowStatus.SCHEDULED)
                .stream()
                .filter(s -> city == null || city.isBlank()
                        || s.getScreen().getVenue().getCity().getName().equalsIgnoreCase(city.trim()))
                .filter(s -> date == null || s.getShowDate().equals(date))
                .map(catalogMapper::toShowResponse)
                .toList();
    }

    @Override
    @Transactional(readOnly = true)
    public ShowResponse getShowById(UUID showId) {
        Show show = showRepository.findDetailedById(showId)
                .orElseThrow(() -> new ResourceNotFoundException("Show not found: " + showId));
        return catalogMapper.toShowResponse(show);
    }

    @Override
    @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_SHOWS, allEntries = true)
    @Transactional
    public ShowResponse createShow(CreateShowRequest request, String correlationId) {
        Event event = eventRepository.findById(request.eventId())
                .orElseThrow(() -> new ResourceNotFoundException("Event not found: " + request.eventId()));
        Screen screen = screenRepository.findWithVenueAndCityById(request.screenId())
                .orElseThrow(() -> new ResourceNotFoundException("Screen not found: " + request.screenId()));

        Instant startTime = request.startTime();
        Instant endTime = startTime.plus(event.getDurationMinutes(), ChronoUnit.MINUTES);

        boolean overlaps = showRepository.existsByScreenIdAndStatusAndStartTimeLessThanAndEndTimeGreaterThan(
                screen.getId(), ShowStatus.SCHEDULED, endTime, startTime
        );
        if (overlaps) {
            throw new ConflictException("SHOW_OVERLAP", "Screen already has a scheduled show during this time window");
        }

        BigDecimal multiplier = request.priceMultiplier() != null ? request.priceMultiplier() : BigDecimal.ONE;
        Show show = Show.builder()
                .event(event)
                .screen(screen)
                .showDate(startTime.atZone(ZoneOffset.UTC).toLocalDate())
                .startTime(startTime)
                .endTime(endTime)
                .priceMultiplier(multiplier.setScale(2, RoundingMode.HALF_UP))
                .status(ShowStatus.SCHEDULED)
                .build();
        Show savedShow = showRepository.save(show);

        List<ShowCreatedEvent.SeatDefinition> seatDefinitions = seatTemplateRepository
                .findAllByScreenIdOrderByRowLabelAscColumnNumberAsc(screen.getId())
                .stream()
                .map(t -> new ShowCreatedEvent.SeatDefinition(
                        t.getSeatNumber(),
                        t.getRowLabel(),
                        t.getColumnNumber(),
                        t.getSeatTier(),
                        t.getDefaultPrice().multiply(multiplier).setScale(2, RoundingMode.HALF_UP)
                ))
                .toList();

        ShowCreatedEvent showCreatedEvent = new ShowCreatedEvent(
                savedShow.getId(),
                event.getId(),
                event.getTitle(),
                event.getCategory().name(),
                screen.getVenue().getId(),
                screen.getVenue().getName(),
                screen.getVenue().getCity().getName(),
                screen.getId(),
                screen.getName(),
                savedShow.getStartTime(),
                seatDefinitions
        );

        outboxWriter.enqueue(
                "Show",
                savedShow.getId().toString(),
                "ShowCreatedEvent",
                KafkaTopics.SHOW_CREATED,
                correlationId,
                showCreatedEvent
        );

        return catalogMapper.toShowResponse(savedShow);
    }

    private Set<UUID> resolveShowEventFilter(String city, LocalDate date) {
        boolean hasCity = city != null && !city.isBlank();
        if (!hasCity && date == null) {
            return null;
        }
        List<UUID> ids;
        if (hasCity && date != null) {
            ids = showRepository.findScheduledEventIdsByCityAndDate(city.trim(), date);
        } else if (hasCity) {
            ids = showRepository.findScheduledEventIdsByCity(city.trim());
        } else {
            ids = showRepository.findScheduledEventIdsByDate(date);
        }
        return new HashSet<>(ids);
    }

    private List<ScreenSeatTemplate> buildSeatTemplates(Screen screen, CreateScreenRequest request) {
        List<ScreenSeatTemplate> templates = new ArrayList<>(request.rows() * request.seatsPerRow());
        for (int r = 0; r < request.rows(); r++) {
            String rowLabel = String.valueOf((char) ('A' + r));
            String tier;
            BigDecimal price;
            if (r < Math.max(1, request.rows() / 3)) {
                tier = "REGULAR";
                price = request.regularPrice();
            } else if (r < Math.max(2, (request.rows() * 2) / 3)) {
                tier = "PREMIUM";
                price = request.premiumPrice();
            } else {
                tier = "VIP";
                price = request.vipPrice();
            }

            for (int c = 1; c <= request.seatsPerRow(); c++) {
                templates.add(ScreenSeatTemplate.builder()
                        .screen(screen)
                        .seatNumber(rowLabel + c)
                        .rowLabel(rowLabel)
                        .columnNumber(c)
                        .seatTier(tier)
                        .defaultPrice(price.setScale(2, RoundingMode.HALF_UP))
                        .build());
            }
        }
        return templates;
    }
}
