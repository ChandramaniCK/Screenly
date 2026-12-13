package com.screenly.catalog.service.impl;

import com.screenly.catalog.dto.request.CreateCityRequest;
import com.screenly.catalog.dto.request.CreateEventRequest;
import com.screenly.catalog.dto.request.CreateScreenRequest;
import com.screenly.catalog.dto.request.CreateShowRequest;
import com.screenly.catalog.dto.request.CreateVenueRequest;
import com.screenly.catalog.dto.request.UpdateCityRequest;
import com.screenly.catalog.dto.request.UpdateSeatTemplatesRequest;
import com.screenly.catalog.dto.request.UpdateShowRequest;
import com.screenly.catalog.dto.response.CityResponse;
import com.screenly.catalog.dto.response.EventResponse;
import com.screenly.catalog.dto.response.ScreenResponse;
import com.screenly.catalog.dto.response.SeatTemplateResponse;
import com.screenly.catalog.dto.response.ShowResponse;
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
import com.screenly.common.dto.PageResponse;
import com.screenly.common.event.KafkaTopics;
import com.screenly.common.event.payload.ShowCreatedEvent;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ResourceNotFoundException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CatalogServiceImplTest {

    @Mock
    private CityRepository cityRepository;
    @Mock
    private VenueRepository venueRepository;
    @Mock
    private ScreenRepository screenRepository;
    @Mock
    private ScreenSeatTemplateRepository seatTemplateRepository;
    @Mock
    private EventRepository eventRepository;
    @Mock
    private ShowRepository showRepository;
    @Mock
    private CatalogOutboxWriter outboxWriter;

    @Spy
    private CatalogMapper catalogMapper = new CatalogMapper();

    @InjectMocks
    private CatalogServiceImpl catalogService;

    @Test
    void createCityShouldRejectDuplicateName() {
        when(cityRepository.existsByNameIgnoreCase("Bengaluru")).thenReturn(true);

        assertThatThrownBy(() -> catalogService.createCity(new CreateCityRequest("Bengaluru", "Karnataka")))
                .isInstanceOf(ConflictException.class);
    }

    @Test
    void updateAndDeleteCityShouldRespectVenueReferences() {
        UUID cityId = UUID.randomUUID();
        City city = City.builder().id(cityId).name("Pune").state("Maharashtra").active(true).build();

        when(cityRepository.findById(cityId)).thenReturn(Optional.of(city));
        when(cityRepository.existsByNameIgnoreCaseAndIdNot("Pune Metro", cityId)).thenReturn(false);
        when(cityRepository.save(any(City.class))).thenAnswer(inv -> inv.getArgument(0));

        CityResponse updated = catalogService.updateCity(cityId, new UpdateCityRequest("Pune Metro", "Maharashtra", true));
        assertThat(updated.name()).isEqualTo("Pune Metro");

        when(venueRepository.existsByCityId(cityId)).thenReturn(true);
        catalogService.deleteCity(cityId);
        assertThat(city.isActive()).isFalse();
        verify(cityRepository, org.mockito.Mockito.times(2)).save(city);

        UUID unusedCityId = UUID.randomUUID();
        City unusedCity = City.builder().id(unusedCityId).name("Jaipur").state("Rajasthan").active(true).build();
        when(cityRepository.findById(unusedCityId)).thenReturn(Optional.of(unusedCity));
        when(venueRepository.existsByCityId(unusedCityId)).thenReturn(false);
        catalogService.deleteCity(unusedCityId);
        verify(cityRepository).delete(unusedCity);
    }

    @Test
    void createVenueShouldFailWhenCityMissing() {
        UUID missingCityId = UUID.randomUUID();
        when(cityRepository.findById(missingCityId)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> catalogService.createVenue(new CreateVenueRequest(missingCityId, "Arena", "Main Rd")))
                .isInstanceOf(ResourceNotFoundException.class);
    }

    @Test
    void createScreenShouldGenerateSeatTemplatesAcrossTiers() {
        UUID venueId = UUID.randomUUID();
        City city = City.builder().id(UUID.randomUUID()).name("Mumbai").state("Maharashtra").active(true).build();
        Venue venue = Venue.builder().id(venueId).city(city).name("Harbour Plex").address("Bandra").build();

        when(venueRepository.findById(venueId)).thenReturn(Optional.of(venue));
        when(screenRepository.save(any(Screen.class))).thenAnswer(inv -> {
            Screen s = inv.getArgument(0);
            s.setId(UUID.randomUUID());
            return s;
        });

        CreateScreenRequest request = new CreateScreenRequest(
                venueId, "Audi 1", 3, 4,
                new BigDecimal("200"), new BigDecimal("350"), new BigDecimal("500")
        );
        ScreenResponse response = catalogService.createScreen(request);

        assertThat(response.totalSeats()).isEqualTo(12);
        ArgumentCaptor<List<ScreenSeatTemplate>> captor = ArgumentCaptor.forClass(List.class);
        verify(seatTemplateRepository).saveAll(captor.capture());
        assertThat(captor.getValue()).hasSize(12);
        assertThat(captor.getValue().stream().map(ScreenSeatTemplate::getSeatTier).distinct())
                .containsExactlyInAnyOrder("REGULAR", "PREMIUM", "VIP");
    }

    @Test
    void updateSeatTemplatesShouldRejectDuplicateSeatNumbers() {
        UUID screenId = UUID.randomUUID();
        Screen screen = Screen.builder().id(screenId).name("Audi 1").totalSeats(10).build();
        when(screenRepository.findWithVenueAndCityById(screenId)).thenReturn(Optional.of(screen));

        UpdateSeatTemplatesRequest duplicateRequest = new UpdateSeatTemplatesRequest(List.of(
                new UpdateSeatTemplatesRequest.SeatTemplateItem("A1", "A", 1, "REGULAR", new BigDecimal("200")),
                new UpdateSeatTemplatesRequest.SeatTemplateItem("a1", "A", 2, "REGULAR", new BigDecimal("200"))
        ));

        assertThatThrownBy(() -> catalogService.updateSeatTemplates(screenId, duplicateRequest))
                .isInstanceOf(BadRequestException.class);
    }

    @Test
    void updateSeatTemplatesShouldReplaceAndRecalculateTotalSeats() {
        UUID screenId = UUID.randomUUID();
        City city = City.builder().id(UUID.randomUUID()).name("Delhi").state("Delhi").active(true).build();
        Venue venue = Venue.builder().id(UUID.randomUUID()).city(city).name("Playhouse").address("CP").build();
        Screen screen = Screen.builder().id(screenId).venue(venue).name("Studio").totalSeats(10).build();

        when(screenRepository.findWithVenueAndCityById(screenId)).thenReturn(Optional.of(screen));
        when(seatTemplateRepository.saveAll(anyList())).thenAnswer(inv -> inv.getArgument(0));
        when(screenRepository.save(any(Screen.class))).thenAnswer(inv -> inv.getArgument(0));

        UpdateSeatTemplatesRequest request = new UpdateSeatTemplatesRequest(List.of(
                new UpdateSeatTemplatesRequest.SeatTemplateItem("A1", "A", 1, "REGULAR", new BigDecimal("250")),
                new UpdateSeatTemplatesRequest.SeatTemplateItem("B1", "B", 1, "VIP", new BigDecimal("550"))
        ));

        List<SeatTemplateResponse> result = catalogService.updateSeatTemplates(screenId, request);

        assertThat(result).hasSize(2);
        assertThat(screen.getTotalSeats()).isEqualTo(2);
        verify(seatTemplateRepository).deleteAllByScreenId(screenId);
        verify(seatTemplateRepository).flush();
    }

    @Test
    void searchEventsShouldFilterPaginateAndSort() {
        UUID e1Id = UUID.randomUUID();
        UUID e2Id = UUID.randomUUID();
        Instant now = Instant.now();

        Event e1 = Event.builder()
                .id(e1Id).title("Alpha Comedy").category(EventCategory.COMEDY)
                .description("Standup night").language("English").durationMinutes(90)
                .ageRating("16+").basePrice(new BigDecimal("300.00")).status(EventStatus.ACTIVE)
                .createdAt(now.minusSeconds(60)).updatedAt(now).build();
        Event e2 = Event.builder()
                .id(e2Id).title("Zeta Symphony").category(EventCategory.CONCERT)
                .description("Orchestra night").language("Instrumental").durationMinutes(120)
                .ageRating("U").basePrice(new BigDecimal("900.00")).status(EventStatus.ACTIVE)
                .createdAt(now).updatedAt(now).build();

        when(showRepository.findScheduledEventIdsByCity("Mumbai")).thenReturn(List.of(e1Id, e2Id));
        when(eventRepository.findAllByStatusOrderByCreatedAtDesc(EventStatus.ACTIVE)).thenReturn(List.of(e2, e1));

        PageResponse<EventResponse> page = catalogService.searchEvents(
                "Mumbai", EventCategory.COMEDY, null, "standup", 0, 10, "title", "asc"
        );

        assertThat(page.totalElements()).isEqualTo(1);
        assertThat(page.content().getFirst().title()).isEqualTo("Alpha Comedy");
    }

    @Test
    void createShowShouldEnqueueShowCreatedOutboxEventWithScaledSeatPrices() {
        UUID eventId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        City city = City.builder().id(UUID.randomUUID()).name("Bengaluru").state("Karnataka").active(true).build();
        Venue venue = Venue.builder().id(UUID.randomUUID()).city(city).name("Grand Plex").address("Indiranagar").build();
        Screen screen = Screen.builder().id(screenId).venue(venue).name("Audi 1").totalSeats(1).build();
        Event event = Event.builder()
                .id(eventId).title("Horizon of Stars").category(EventCategory.MOVIE)
                .description("Sci-fi").language("English").durationMinutes(120)
                .ageRating("UA").basePrice(new BigDecimal("250.00")).status(EventStatus.ACTIVE)
                .createdAt(Instant.now()).updatedAt(Instant.now()).build();

        when(eventRepository.findById(eventId)).thenReturn(Optional.of(event));
        when(screenRepository.findWithVenueAndCityById(screenId)).thenReturn(Optional.of(screen));
        when(showRepository.existsByScreenIdAndStatusAndStartTimeLessThanAndEndTimeGreaterThan(
                eq(screenId), eq(ShowStatus.SCHEDULED), any(), any()
        )).thenReturn(false);
        when(showRepository.save(any(Show.class))).thenAnswer(inv -> {
            Show s = inv.getArgument(0);
            s.setId(UUID.randomUUID());
            return s;
        });
        when(seatTemplateRepository.findAllByScreenIdOrderByRowLabelAscColumnNumberAsc(screenId)).thenReturn(List.of(
                ScreenSeatTemplate.builder()
                        .id(UUID.randomUUID()).screen(screen).seatNumber("A1")
                        .rowLabel("A").columnNumber(1).seatTier("REGULAR")
                        .defaultPrice(new BigDecimal("200.00")).build()
        ));

        Instant start = Instant.now().plus(1, ChronoUnit.DAYS);
        ShowResponse show = catalogService.createShow(
                new CreateShowRequest(eventId, screenId, start, new BigDecimal("1.50")),
                "corr-abc"
        );

        assertThat(show.eventTitle()).isEqualTo("Horizon of Stars");
        assertThat(show.basePrice()).isEqualByComparingTo("375.00");

        ArgumentCaptor<ShowCreatedEvent> eventCaptor = ArgumentCaptor.forClass(ShowCreatedEvent.class);
        verify(outboxWriter).enqueue(
                eq("Show"),
                eq(show.id().toString()),
                eq("ShowCreatedEvent"),
                eq(KafkaTopics.SHOW_CREATED),
                eq("corr-abc"),
                eventCaptor.capture()
        );
        assertThat(eventCaptor.getValue().seats()).hasSize(1);
        assertThat(eventCaptor.getValue().seats().getFirst().price()).isEqualByComparingTo("300.00");
    }

    @Test
    void createShowShouldRejectOverlappingWindowAndArchivedEvents() {
        UUID eventId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        Event archived = Event.builder().id(eventId).status(EventStatus.ARCHIVED).durationMinutes(90).build();
        when(eventRepository.findById(eventId)).thenReturn(Optional.of(archived));

        assertThatThrownBy(() -> catalogService.createShow(
                new CreateShowRequest(eventId, screenId, Instant.now().plus(1, ChronoUnit.DAYS), BigDecimal.ONE),
                null
        )).isInstanceOf(BadRequestException.class);

        Event active = Event.builder().id(eventId).status(EventStatus.ACTIVE).durationMinutes(120).build();
        Screen screen = Screen.builder().id(screenId).name("Audi 1").totalSeats(10).build();
        when(eventRepository.findById(eventId)).thenReturn(Optional.of(active));
        when(screenRepository.findWithVenueAndCityById(screenId)).thenReturn(Optional.of(screen));
        when(showRepository.existsByScreenIdAndStatusAndStartTimeLessThanAndEndTimeGreaterThan(
                eq(screenId), eq(ShowStatus.SCHEDULED), any(), any()
        )).thenReturn(true);

        assertThatThrownBy(() -> catalogService.createShow(
                new CreateShowRequest(eventId, screenId, Instant.now().plus(1, ChronoUnit.DAYS), BigDecimal.ONE),
                null
        )).isInstanceOf(ConflictException.class);
    }

    @Test
    void updateShowShouldCheckOverlapExcludingCurrentShow() {
        UUID showId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        City city = City.builder().id(UUID.randomUUID()).name("Bengaluru").state("KA").active(true).build();
        Venue venue = Venue.builder().id(UUID.randomUUID()).city(city).name("Plex").address("Road").build();
        Screen screen = Screen.builder().id(screenId).venue(venue).name("Audi 1").totalSeats(10).build();
        Event event = Event.builder().id(UUID.randomUUID()).title("Show").category(EventCategory.MOVIE)
                .durationMinutes(100).basePrice(new BigDecimal("200.00")).build();
        Show show = Show.builder().id(showId).event(event).screen(screen).status(ShowStatus.SCHEDULED)
                .priceMultiplier(BigDecimal.ONE).build();

        when(showRepository.findDetailedById(showId)).thenReturn(Optional.of(show));
        when(showRepository.existsByScreenIdAndStatusAndIdNotAndStartTimeLessThanAndEndTimeGreaterThan(
                eq(screenId), eq(ShowStatus.SCHEDULED), eq(showId), any(), any()
        )).thenReturn(true);

        assertThatThrownBy(() -> catalogService.updateShow(
                showId,
                new UpdateShowRequest(Instant.now().plus(2, ChronoUnit.DAYS), BigDecimal.ONE, ShowStatus.SCHEDULED)
        )).isInstanceOf(ConflictException.class);
    }
}
