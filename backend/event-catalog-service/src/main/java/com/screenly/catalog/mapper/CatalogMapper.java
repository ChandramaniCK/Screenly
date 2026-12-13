package com.screenly.catalog.mapper;

import com.screenly.catalog.dto.response.CityResponse;
import com.screenly.catalog.dto.response.EventResponse;
import com.screenly.catalog.dto.response.ScreenResponse;
import com.screenly.catalog.dto.response.SeatTemplateResponse;
import com.screenly.catalog.dto.response.ShowResponse;
import com.screenly.catalog.dto.response.VenueResponse;
import com.screenly.catalog.entity.City;
import com.screenly.catalog.entity.Event;
import com.screenly.catalog.entity.Screen;
import com.screenly.catalog.entity.ScreenSeatTemplate;
import com.screenly.catalog.entity.Show;
import com.screenly.catalog.entity.Venue;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;

@Component
public class CatalogMapper {

    public CityResponse toCityResponse(City city) {
        return new CityResponse(city.getId(), city.getName(), city.getState(), city.isActive());
    }

    public VenueResponse toVenueResponse(Venue venue) {
        return new VenueResponse(
                venue.getId(),
                venue.getCity().getId(),
                venue.getCity().getName(),
                venue.getName(),
                venue.getAddress()
        );
    }

    public ScreenResponse toScreenResponse(Screen screen) {
        return new ScreenResponse(
                screen.getId(),
                screen.getVenue().getId(),
                screen.getVenue().getName(),
                screen.getName(),
                screen.getTotalSeats()
        );
    }

    public EventResponse toEventResponse(Event event) {
        return new EventResponse(
                event.getId(),
                event.getTitle(),
                event.getCategory(),
                event.getDescription(),
                event.getLanguage(),
                event.getDurationMinutes(),
                event.getAgeRating(),
                event.getPosterUrl(),
                event.getBasePrice(),
                event.getStatus(),
                event.getCreatedAt(),
                event.getUpdatedAt()
        );
    }

    public ShowResponse toShowResponse(Show show) {
        BigDecimal effectiveBase = show.getEvent().getBasePrice()
                .multiply(show.getPriceMultiplier())
                .setScale(2, RoundingMode.HALF_UP);

        return new ShowResponse(
                show.getId(),
                show.getEvent().getId(),
                show.getEvent().getTitle(),
                show.getEvent().getCategory().name(),
                show.getScreen().getVenue().getId(),
                show.getScreen().getVenue().getName(),
                show.getScreen().getVenue().getAddress(),
                show.getScreen().getVenue().getCity().getName(),
                show.getScreen().getId(),
                show.getScreen().getName(),
                show.getShowDate(),
                show.getStartTime(),
                show.getEndTime(),
                show.getPriceMultiplier(),
                effectiveBase,
                show.getStatus()
        );
    }

    public SeatTemplateResponse toSeatTemplateResponse(ScreenSeatTemplate template) {
        return new SeatTemplateResponse(
                template.getId(),
                template.getScreen().getId(),
                template.getSeatNumber(),
                template.getRowLabel(),
                template.getColumnNumber(),
                template.getSeatTier(),
                template.getDefaultPrice()
        );
    }
}
