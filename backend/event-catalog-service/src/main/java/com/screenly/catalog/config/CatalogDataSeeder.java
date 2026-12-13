package com.screenly.catalog.config;

import com.screenly.catalog.dto.request.CreateCityRequest;
import com.screenly.catalog.dto.request.CreateEventRequest;
import com.screenly.catalog.dto.request.CreateScreenRequest;
import com.screenly.catalog.dto.request.CreateShowRequest;
import com.screenly.catalog.dto.request.CreateVenueRequest;
import com.screenly.catalog.dto.response.CityResponse;
import com.screenly.catalog.dto.response.EventResponse;
import com.screenly.catalog.dto.response.ScreenResponse;
import com.screenly.catalog.dto.response.VenueResponse;
import com.screenly.catalog.entity.EventCategory;
import com.screenly.catalog.repository.CityRepository;
import com.screenly.catalog.service.CatalogService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/**
 * Seeds sample cities, venues, screens, events, and scheduled shows for local development when empty.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class CatalogDataSeeder implements ApplicationRunner {

    private final CityRepository cityRepository;
    private final CatalogService catalogService;

    @Value("${screenly.catalog.seed-enabled:true}")
    private boolean seedEnabled;

    @Override
    public void run(ApplicationArguments args) {
        if (!seedEnabled || cityRepository.count() > 0) {
            return;
        }

        CityResponse bengaluru = catalogService.createCity(new CreateCityRequest("Bengaluru", "Karnataka"));
        CityResponse mumbai = catalogService.createCity(new CreateCityRequest("Mumbai", "Maharashtra"));
        CityResponse delhi = catalogService.createCity(new CreateCityRequest("Delhi", "Delhi"));

        VenueResponse blrPlex = catalogService.createVenue(new CreateVenueRequest(
                bengaluru.id(), "Screenly Grand IMAX", "100 Feet Road, Indiranagar, Bengaluru"
        ));
        VenueResponse bomArena = catalogService.createVenue(new CreateVenueRequest(
                mumbai.id(), "Harbourfront Live Arena", "Bandra West, Mumbai"
        ));
        VenueResponse delStage = catalogService.createVenue(new CreateVenueRequest(
                delhi.id(), "Capital Arts Playhouse", "Connaught Place, New Delhi"
        ));

        ScreenResponse blrScreen1 = catalogService.createScreen(new CreateScreenRequest(
                blrPlex.id(), "Audi 1", 6, 10,
                new BigDecimal("250.00"), new BigDecimal("380.00"), new BigDecimal("520.00")
        ));
        ScreenResponse bomHall = catalogService.createScreen(new CreateScreenRequest(
                bomArena.id(), "Main Stage Hall", 6, 10,
                new BigDecimal("600.00"), new BigDecimal("950.00"), new BigDecimal("1400.00")
        ));
        ScreenResponse delHall = catalogService.createScreen(new CreateScreenRequest(
                delStage.id(), "Studio Auditorium", 5, 8,
                new BigDecimal("400.00"), new BigDecimal("650.00"), new BigDecimal("900.00")
        ));

        EventResponse movie = catalogService.createEvent(new CreateEventRequest(
                "Horizon of Stars",
                EventCategory.MOVIE,
                "An original sci-fi expedition across an uncharted orbital station.",
                "English",
                142,
                "UA",
                "https://images.unsplash.com/photo-1536440136628-849c177e76a1?auto=format&fit=crop&w=800&q=80",
                new BigDecimal("250.00")
        ));
        EventResponse comedy = catalogService.createEvent(new CreateEventRequest(
                "Late Night Standup Collective",
                EventCategory.COMEDY,
                "An evening of sharp observational stand-up comedy with touring comics.",
                "English",
                90,
                "16+",
                "https://images.unsplash.com/photo-1585699324551-f6c309eedeca?auto=format&fit=crop&w=800&q=80",
                new BigDecimal("400.00")
        ));
        EventResponse concert = catalogService.createEvent(new CreateEventRequest(
                "Neon Echoes Symphony Live",
                EventCategory.CONCERT,
                "Synth-orchestral live performance featuring acoustic and electronic ensembles.",
                "Instrumental",
                120,
                "All Ages",
                "https://images.unsplash.com/photo-1501386761578-eac5c94b800a?auto=format&fit=crop&w=800&q=80",
                new BigDecimal("600.00")
        ));
        EventResponse theatre = catalogService.createEvent(new CreateEventRequest(
                "The Clockmaker's Courtyard",
                EventCategory.THEATRE,
                "A contemporary stage drama set inside an old heritage courtyard.",
                "Hindi",
                110,
                "U",
                "https://images.unsplash.com/photo-1503095396549-807759245b35?auto=format&fit=crop&w=800&q=80",
                new BigDecimal("400.00")
        ));
        EventResponse liveEvent = catalogService.createEvent(new CreateEventRequest(
                "City Makers & Acoustic Night",
                EventCategory.LIVE_EVENT,
                "Curated open-air showcase combining indie storytelling and live acoustic sets.",
                "English",
                105,
                "All Ages",
                "https://images.unsplash.com/photo-1492684223066-81342ee5ff30?auto=format&fit=crop&w=800&q=80",
                new BigDecimal("450.00")
        ));

        Instant tomorrow = Instant.now().plus(1, ChronoUnit.DAYS).truncatedTo(ChronoUnit.HOURS);
        catalogService.createShow(new CreateShowRequest(movie.id(), blrScreen1.id(), tomorrow.plus(10, ChronoUnit.HOURS), new BigDecimal("1.00")), "seed-init");
        catalogService.createShow(new CreateShowRequest(movie.id(), blrScreen1.id(), tomorrow.plus(15, ChronoUnit.HOURS), new BigDecimal("1.20")), "seed-init");
        catalogService.createShow(new CreateShowRequest(concert.id(), bomHall.id(), tomorrow.plus(18, ChronoUnit.HOURS), new BigDecimal("1.00")), "seed-init");
        catalogService.createShow(new CreateShowRequest(comedy.id(), delHall.id(), tomorrow.plus(19, ChronoUnit.HOURS), new BigDecimal("1.00")), "seed-init");
        catalogService.createShow(new CreateShowRequest(theatre.id(), delHall.id(), tomorrow.plus(40, ChronoUnit.HOURS), new BigDecimal("1.00")), "seed-init");
        catalogService.createShow(new CreateShowRequest(liveEvent.id(), bomHall.id(), tomorrow.plus(44, ChronoUnit.HOURS), new BigDecimal("1.10")), "seed-init");

        log.info("Seeded Screenly default catalog data (cities, venues, screens, events, shows).");
    }
}
