package com.screenly.catalog.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.catalog.config.SecurityConfig;
import com.screenly.catalog.dto.request.CreateCityRequest;
import com.screenly.catalog.dto.request.CreateEventRequest;
import com.screenly.catalog.dto.response.CityResponse;
import com.screenly.catalog.dto.response.EventResponse;
import com.screenly.catalog.dto.response.ShowResponse;
import com.screenly.catalog.entity.EventCategory;
import com.screenly.catalog.entity.EventStatus;
import com.screenly.catalog.entity.ShowStatus;
import com.screenly.catalog.service.CatalogService;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.security.SecurityHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = {PublicCatalogController.class, AdminCatalogController.class})
@Import(SecurityConfig.class)
class CatalogControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockitoBean
    private CatalogService catalogService;

    @Test
    void publicCatalogEndpointsShouldAllowUnauthenticatedAccess() throws Exception {
        UUID eventId = UUID.randomUUID();
        EventResponse event = new EventResponse(
                eventId, "Horizon of Stars", EventCategory.MOVIE, "Sci-fi", "English",
                142, "UA", null, new BigDecimal("250.00"), EventStatus.ACTIVE, Instant.now(), Instant.now()
        );

        when(catalogService.listActiveCities())
                .thenReturn(List.of(new CityResponse(UUID.randomUUID(), "Bengaluru", "Karnataka", true)));
        when(catalogService.searchEvents(any(), any(), any(), any(), anyInt(), anyInt(), any(), any()))
                .thenReturn(new PageResponse<>(List.of(event), 0, 20, 1, 1, true));
        when(catalogService.listShowsForEvent(eventId, "Bengaluru", null, null))
                .thenReturn(List.of(new ShowResponse(
                        UUID.randomUUID(), eventId, "Horizon of Stars", "MOVIE",
                        UUID.randomUUID(), "Grand Plex", "Indiranagar", "Bengaluru",
                        UUID.randomUUID(), "Audi 1", LocalDate.now().plusDays(1),
                        Instant.now().plusSeconds(3600), Instant.now().plusSeconds(10800),
                        BigDecimal.ONE, new BigDecimal("250.00"), ShowStatus.SCHEDULED
                )));

        mockMvc.perform(get("/api/catalog/cities"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[0].name").value("Bengaluru"));

        mockMvc.perform(get("/api/catalog/events").param("category", "MOVIE"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.content[0].title").value("Horizon of Stars"));

        mockMvc.perform(get("/api/catalog/events/{id}/shows", eventId).param("city", "Bengaluru"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data[0].venueName").value("Grand Plex"));
    }

    @Test
    void publicCatalogShouldReturn404And400OnErrors() throws Exception {
        UUID missingId = UUID.randomUUID();
        when(catalogService.getEventById(missingId))
                .thenThrow(new ResourceNotFoundException("Event not found: " + missingId));

        mockMvc.perform(get("/api/catalog/events/{id}", missingId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode").value("RESOURCE_NOT_FOUND"));

        mockMvc.perform(get("/api/catalog/events/not-a-uuid"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("BAD_REQUEST"));
    }

    @Test
    void adminEndpointsShouldEnforceAuthenticationAndAdminRole() throws Exception {
        CreateCityRequest cityRequest = new CreateCityRequest("Hyderabad", "Telangana");

        mockMvc.perform(post("/api/admin/catalog/cities")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(cityRequest)))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));

        mockMvc.perform(post("/api/admin/catalog/cities")
                        .header(SecurityHeaders.HEADER_USER_ID, UUID.randomUUID().toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "USER")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(cityRequest)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("FORBIDDEN"));

        when(catalogService.createCity(any(CreateCityRequest.class)))
                .thenReturn(new CityResponse(UUID.randomUUID(), "Hyderabad", "Telangana", true));

        mockMvc.perform(post("/api/admin/catalog/cities")
                        .header(SecurityHeaders.HEADER_USER_ID, UUID.randomUUID().toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(cityRequest)))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.data.name").value("Hyderabad"));
    }

    @Test
    void adminCreateEventShouldValidateRequestBodyAndArchiveShouldSucceed() throws Exception {
        CreateEventRequest invalid = new CreateEventRequest(
                "", EventCategory.MOVIE, "", "", 5, "", null, BigDecimal.ZERO
        );

        mockMvc.perform(post("/api/admin/catalog/events")
                        .header(SecurityHeaders.HEADER_USER_ID, UUID.randomUUID().toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalid)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.validationErrors.title").exists())
                .andExpect(jsonPath("$.validationErrors.durationMinutes").exists());

        mockMvc.perform(delete("/api/admin/catalog/events/{id}", UUID.randomUUID())
                        .header(SecurityHeaders.HEADER_USER_ID, UUID.randomUUID().toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true));
    }
}
