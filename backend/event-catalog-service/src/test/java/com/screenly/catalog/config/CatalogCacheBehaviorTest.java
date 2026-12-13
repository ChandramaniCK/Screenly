package com.screenly.catalog.config;

import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.screenly.catalog.dto.request.CreateCityRequest;
import com.screenly.catalog.dto.request.UpdateEventRequest;
import com.screenly.catalog.dto.response.CityResponse;
import com.screenly.catalog.dto.response.EventResponse;
import com.screenly.catalog.entity.City;
import com.screenly.catalog.entity.Event;
import com.screenly.catalog.entity.EventCategory;
import com.screenly.catalog.entity.EventStatus;
import com.screenly.catalog.event.CatalogOutboxWriter;
import com.screenly.catalog.mapper.CatalogMapper;
import com.screenly.catalog.repository.CityRepository;
import com.screenly.catalog.repository.EventRepository;
import com.screenly.catalog.repository.ScreenRepository;
import com.screenly.catalog.repository.ScreenSeatTemplateRepository;
import com.screenly.catalog.repository.ShowRepository;
import com.screenly.catalog.repository.VenueRepository;
import com.screenly.catalog.service.CatalogService;
import com.screenly.catalog.service.impl.CatalogServiceImpl;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.cache.concurrent.ConcurrentMapCacheManager;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.test.context.junit.jupiter.SpringJUnitConfig;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringJUnitConfig(classes = CatalogCacheBehaviorTest.TestCacheConfig.class)
class CatalogCacheBehaviorTest {

    @Autowired
    private CatalogService catalogService;

    @Autowired
    private CityRepository cityRepository;

    @Autowired
    private EventRepository eventRepository;

    @Test
    void citiesCacheShouldHitOnRepeatedReadsAndEvictOnCreate() {
        when(cityRepository.findAllByActiveTrueOrderByNameAsc()).thenReturn(
                List.of(City.builder().id(UUID.randomUUID()).name("Bengaluru").state("KA").active(true).build())
        );

        catalogService.listActiveCities();
        catalogService.listActiveCities();
        verify(cityRepository, times(1)).findAllByActiveTrueOrderByNameAsc();

        when(cityRepository.existsByNameIgnoreCase("Chennai")).thenReturn(false);
        when(cityRepository.save(any(City.class))).thenAnswer(inv -> {
            City c = inv.getArgument(0);
            c.setId(UUID.randomUUID());
            return c;
        });
        catalogService.createCity(new CreateCityRequest("Chennai", "Tamil Nadu"));

        catalogService.listActiveCities();
        verify(cityRepository, times(2)).findAllByActiveTrueOrderByNameAsc();
    }

    @Test
    void eventDetailsCacheShouldEvictAfterUpdate() {
        UUID eventId = UUID.randomUUID();
        Event event = Event.builder()
                .id(eventId).title("Initial").category(EventCategory.COMEDY)
                .description("Desc").language("English").durationMinutes(90)
                .ageRating("16+").basePrice(new BigDecimal("300.00")).status(EventStatus.ACTIVE)
                .createdAt(Instant.now()).updatedAt(Instant.now()).build();

        when(eventRepository.findById(eventId)).thenReturn(Optional.of(event));
        when(eventRepository.save(any(Event.class))).thenAnswer(inv -> inv.getArgument(0));

        assertThat(catalogService.getEventById(eventId).title()).isEqualTo("Initial");
        assertThat(catalogService.getEventById(eventId).title()).isEqualTo("Initial");
        verify(eventRepository, times(1)).findById(eventId);

        catalogService.updateEvent(eventId, new UpdateEventRequest(
                "Updated Title", EventCategory.COMEDY, "Desc", "English",
                90, "16+", null, new BigDecimal("350.00"), EventStatus.ACTIVE
        ));

        assertThat(catalogService.getEventById(eventId).title()).isEqualTo("Updated Title");
        verify(eventRepository, times(3)).findById(eventId);
    }

    @Test
    void redisJacksonSerializerShouldRoundTripJava21RecordLists() {
        ObjectMapper mapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        JavaType cityListType = mapper.getTypeFactory().constructCollectionType(List.class, CityResponse.class);
        Jackson2JsonRedisSerializer<List<CityResponse>> serializer = new Jackson2JsonRedisSerializer<>(mapper, cityListType);

        List<CityResponse> original = List.of(new CityResponse(UUID.randomUUID(), "Mumbai", "MH", true));
        byte[] bytes = serializer.serialize(original);
        List<CityResponse> restored = serializer.deserialize(bytes);

        assertThat(restored).containsExactlyElementsOf(original);
        assertThat(restored.getFirst()).isInstanceOf(CityResponse.class);
    }

    @Configuration
    @EnableCaching
    static class TestCacheConfig {

        @Bean
        CacheManager cacheManager() {
            return new ConcurrentMapCacheManager(
                    RedisCacheConfig.CACHE_CITIES,
                    RedisCacheConfig.CACHE_EVENT_DETAILS,
                    RedisCacheConfig.CACHE_EVENT_SHOWS
            );
        }

        @Bean
        CityRepository cityRepository() {
            return Mockito.mock(CityRepository.class);
        }

        @Bean
        VenueRepository venueRepository() {
            return Mockito.mock(VenueRepository.class);
        }

        @Bean
        ScreenRepository screenRepository() {
            return Mockito.mock(ScreenRepository.class);
        }

        @Bean
        ScreenSeatTemplateRepository seatTemplateRepository() {
            return Mockito.mock(ScreenSeatTemplateRepository.class);
        }

        @Bean
        EventRepository eventRepository() {
            return Mockito.mock(EventRepository.class);
        }

        @Bean
        ShowRepository showRepository() {
            return Mockito.mock(ShowRepository.class);
        }

        @Bean
        CatalogOutboxWriter catalogOutboxWriter() {
            return Mockito.mock(CatalogOutboxWriter.class);
        }

        @Bean
        CatalogService catalogService(
                CityRepository cityRepository,
                VenueRepository venueRepository,
                ScreenRepository screenRepository,
                ScreenSeatTemplateRepository seatTemplateRepository,
                EventRepository eventRepository,
                ShowRepository showRepository,
                CatalogOutboxWriter outboxWriter
        ) {
            return new CatalogServiceImpl(
                    cityRepository,
                    venueRepository,
                    screenRepository,
                    seatTemplateRepository,
                    eventRepository,
                    showRepository,
                    new CatalogMapper(),
                    outboxWriter
            );
        }
    }
}
