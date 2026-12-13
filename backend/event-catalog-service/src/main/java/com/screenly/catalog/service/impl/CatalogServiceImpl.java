package com.screenly.catalog.service.impl;

import com.screenly.catalog.config.RedisCacheConfig;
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
import com.screenly.common.dto.PageResponse;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.ShowCreatedEvent;
import com.screenly.common.exception.BadRequestException;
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
import java.util.Comparator;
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
    @Caching(evict = {
            @CacheEvict(value = RedisCacheConfig.CACHE_CITIES, allEntries = true),
            @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_SHOWS, allEntries = true)
    })
    @Transactional
    public CityResponse updateCity(UUID cityId, UpdateCityRequest request) {
        City city = cityRepository.findById(cityId)
                .orElseThrow(() -> new ResourceNotFoundException("City not found: " + cityId));
        String normalizedName = request.name().trim();
        if (cityRepository.existsByNameIgnoreCaseAndIdNot(normalizedName, cityId)) {
            throw new ConflictException("CITY_EXISTS", "City already exists: " + normalizedName);
        }
        city.setName(normalizedName);
        city.setState(request.state().trim());
        city.setActive(request.active());
        return catalogMapper.toCityResponse(cityRepository.save(city));
    }

    @Override
    @Caching(evict = {
            @CacheEvict(value = RedisCacheConfig.CACHE_CITIES, allEntries = true),
            @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_SHOWS, allEntries = true)
    })
    @Transactional
    public void deleteCity(UUID cityId) {
        City city = cityRepository.findById(cityId)
                .orElseThrow(() -> new ResourceNotFoundException("City not found: " + cityId));
        if (venueRepository.existsByCityId(cityId)) {
            city.setActive(false);
            cityRepository.save(city);
        } else {
            cityRepository.delete(city);
        }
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
    @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_SHOWS, allEntries = true)
    @Transactional
    public VenueResponse updateVenue(UUID venueId, UpdateVenueRequest request) {
        Venue venue = venueRepository.findById(venueId)
                .orElseThrow(() -> new ResourceNotFoundException("Venue not found: " + venueId));
        City city = cityRepository.findById(request.cityId())
                .orElseThrow(() -> new ResourceNotFoundException("City not found: " + request.cityId()));

        venue.setCity(city);
        venue.setName(request.name().trim());
        venue.setAddress(request.address().trim());
        return catalogMapper.toVenueResponse(venueRepository.save(venue));
    }

    @Override
    @Transactional(readOnly = true)
    public List<ScreenResponse> listScreensByVenue(UUID venueId) {
        if (!venueRepository.existsById(venueId)) {
            throw new ResourceNotFoundException("Venue not found: " + venueId);
        }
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
    @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_SHOWS, allEntries = true)
    @Transactional
    public ScreenResponse updateScreen(UUID screenId, UpdateScreenRequest request) {
        Screen screen = screenRepository.findWithVenueAndCityById(screenId)
                .orElseThrow(() -> new ResourceNotFoundException("Screen not found: " + screenId));
        screen.setName(request.name().trim());
        return catalogMapper.toScreenResponse(screenRepository.save(screen));
    }

    @Override
    @Transactional(readOnly = true)
    public List<SeatTemplateResponse> getSeatTemplates(UUID screenId) {
        if (!screenRepository.existsById(screenId)) {
            throw new ResourceNotFoundException("Screen not found: " + screenId);
        }
        return seatTemplateRepository.findAllByScreenIdOrderByRowLabelAscColumnNumberAsc(screenId)
                .stream()
                .map(catalogMapper::toSeatTemplateResponse)
                .toList();
    }

    @Override
    @Transactional
    public List<SeatTemplateResponse> updateSeatTemplates(UUID screenId, UpdateSeatTemplatesRequest request) {
        Screen screen = screenRepository.findWithVenueAndCityById(screenId)
                .orElseThrow(() -> new ResourceNotFoundException("Screen not found: " + screenId));

        Set<String> seenSeatNumbers = new HashSet<>();
        List<ScreenSeatTemplate> updated = new ArrayList<>(request.seats().size());
        for (UpdateSeatTemplatesRequest.SeatTemplateItem item : request.seats()) {
            String normalizedSeat = item.seatNumber().trim().toUpperCase();
            if (!seenSeatNumbers.add(normalizedSeat)) {
                throw new BadRequestException("DUPLICATE_SEAT", "Duplicate seat number in template: " + normalizedSeat);
            }
            updated.add(ScreenSeatTemplate.builder()
                    .screen(screen)
                    .seatNumber(normalizedSeat)
                    .rowLabel(item.rowLabel().trim().toUpperCase())
                    .columnNumber(item.columnNumber())
                    .seatTier(item.seatTier().trim().toUpperCase())
                    .defaultPrice(item.defaultPrice().setScale(2, RoundingMode.HALF_UP))
                    .build());
        }

        seatTemplateRepository.deleteAllByScreenId(screenId);
        seatTemplateRepository.flush();
        List<ScreenSeatTemplate> saved = seatTemplateRepository.saveAll(updated);

        screen.setTotalSeats(saved.size());
        screenRepository.save(screen);

        return saved.stream()
                .sorted(Comparator.comparing(ScreenSeatTemplate::getRowLabel)
                        .thenComparingInt(ScreenSeatTemplate::getColumnNumber))
                .map(catalogMapper::toSeatTemplateResponse)
                .toList();
    }

    @Override
    @Transactional(readOnly = true)
    public PageResponse<EventResponse> searchEvents(
            String city,
            EventCategory category,
            LocalDate date,
            String query,
            int page,
            int size,
            String sortBy,
            String sortDir
    ) {
        Set<UUID> matchingShowEventIds = resolveShowEventFilter(city, date);
        String loweredQuery = (query != null && !query.isBlank()) ? query.trim().toLowerCase() : null;

        Comparator<Event> comparator = buildEventComparator(sortBy, sortDir);

        List<EventResponse> filtered = eventRepository.findAllByStatusOrderByCreatedAtDesc(EventStatus.ACTIVE)
                .stream()
                .filter(e -> category == null || e.getCategory() == category)
                .filter(e -> matchingShowEventIds == null || matchingShowEventIds.contains(e.getId()))
                .filter(e -> loweredQuery == null
                        || e.getTitle().toLowerCase().contains(loweredQuery)
                        || e.getDescription().toLowerCase().contains(loweredQuery))
                .sorted(comparator)
                .map(catalogMapper::toEventResponse)
                .toList();

        int safePage = Math.max(page, 0);
        int safeSize = Math.min(Math.max(size, 1), 100);
        int totalElements = filtered.size();
        int totalPages = totalElements == 0 ? 0 : (int) Math.ceil((double) totalElements / safeSize);
        int fromIndex = Math.min(safePage * safeSize, totalElements);
        int toIndex = Math.min(fromIndex + safeSize, totalElements);
        boolean last = totalPages == 0 || safePage >= totalPages - 1;

        return new PageResponse<>(
                filtered.subList(fromIndex, toIndex),
                safePage,
                safeSize,
                totalElements,
                totalPages,
                last
        );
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
            key = "#eventId + ':' + (#city == null ? '' : #city.toLowerCase()) + ':' + (#date == null ? '' : #date) + ':' + (#venueId == null ? '' : #venueId)"
    )
    @Transactional(readOnly = true)
    public List<ShowResponse> listShowsForEvent(UUID eventId, String city, LocalDate date, UUID venueId) {
        if (!eventRepository.existsById(eventId)) {
            throw new ResourceNotFoundException("Event not found: " + eventId);
        }
        return showRepository.findAllByEventIdAndStatusOrderByStartTimeAsc(eventId, ShowStatus.SCHEDULED)
                .stream()
                .filter(s -> city == null || city.isBlank()
                        || s.getScreen().getVenue().getCity().getName().equalsIgnoreCase(city.trim()))
                .filter(s -> date == null || s.getShowDate().equals(date))
                .filter(s -> venueId == null || s.getScreen().getVenue().getId().equals(venueId))
                .map(catalogMapper::toShowResponse)
                .toList();
    }

    @Override
    @Transactional(readOnly = true)
    public List<ShowResponse> listShows(String city, LocalDate date, UUID venueId, UUID eventId) {
        return showRepository.findAllByStatusOrderByStartTimeAsc(ShowStatus.SCHEDULED)
                .stream()
                .filter(s -> eventId == null || s.getEvent().getId().equals(eventId))
                .filter(s -> venueId == null || s.getScreen().getVenue().getId().equals(venueId))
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
        if (event.getStatus() != EventStatus.ACTIVE) {
            throw new BadRequestException("EVENT_ARCHIVED", "Cannot schedule a show for an archived event");
        }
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

    @Override
    @CacheEvict(value = RedisCacheConfig.CACHE_EVENT_SHOWS, allEntries = true)
    @Transactional
    public ShowResponse updateShow(UUID showId, UpdateShowRequest request) {
        Show show = showRepository.findDetailedById(showId)
                .orElseThrow(() -> new ResourceNotFoundException("Show not found: " + showId));

        Instant startTime = request.startTime();
        Instant endTime = startTime.plus(show.getEvent().getDurationMinutes(), ChronoUnit.MINUTES);

        if (request.status() == ShowStatus.SCHEDULED) {
            boolean overlaps = showRepository.existsByScreenIdAndStatusAndIdNotAndStartTimeLessThanAndEndTimeGreaterThan(
                    show.getScreen().getId(), ShowStatus.SCHEDULED, showId, endTime, startTime
            );
            if (overlaps) {
                throw new ConflictException("SHOW_OVERLAP", "Screen already has a scheduled show during this time window");
            }
        }

        show.setShowDate(startTime.atZone(ZoneOffset.UTC).toLocalDate());
        show.setStartTime(startTime);
        show.setEndTime(endTime);
        show.setPriceMultiplier(request.priceMultiplier().setScale(2, RoundingMode.HALF_UP));
        show.setStatus(request.status());

        return catalogMapper.toShowResponse(showRepository.save(show));
    }

    private Comparator<Event> buildEventComparator(String sortBy, String sortDir) {
        String normalizedField = sortBy == null ? "createdAt" : sortBy.trim().toLowerCase();
        Comparator<Event> comparator = switch (normalizedField) {
            case "title" -> Comparator.comparing(e -> e.getTitle().toLowerCase());
            case "baseprice", "price" -> Comparator.comparing(Event::getBasePrice);
            default -> Comparator.comparing(Event::getCreatedAt);
        };
        if ("asc".equalsIgnoreCase(sortDir)) {
            return comparator;
        }
        return comparator.reversed();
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
