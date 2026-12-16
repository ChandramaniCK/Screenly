package com.screenly.inventory.controller;

import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.InternalServiceAssertionService;
import com.screenly.common.security.SecurityHeaders;
import com.screenly.inventory.config.GatewayHeaderAuthFilter;
import com.screenly.inventory.config.InternalAuthConfig;
import com.screenly.inventory.config.InternalServiceAuthConfig;
import com.screenly.inventory.config.SecurityConfig;
import com.screenly.inventory.dto.response.SeatAvailabilityResponse;
import com.screenly.inventory.dto.response.ShowSeatAvailabilityResponse;
import com.screenly.inventory.exception.GlobalExceptionHandler;
import com.screenly.inventory.service.InventoryQueryService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = PublicInventoryController.class)
@Import({
        SecurityConfig.class,
        GatewayHeaderAuthFilter.class,
        InternalAuthConfig.class,
        InternalServiceAuthConfig.class,
        GlobalExceptionHandler.class
})
@TestPropertySource(properties = {
        "screenly.internal-auth.secret=test-inventory-internal-auth-secret-minimum-32-chars!!",
        "screenly.internal-auth.max-age-seconds=60",
        "screenly.internal-service-auth.secret=test-inventory-internal-service-secret-min-32-chars!!",
        "screenly.internal-service-auth.max-age-seconds=60"
})
class PublicInventoryControllerTest {

    private static final String SERVICE_SECRET = "test-inventory-internal-service-secret-min-32-chars!!";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private InternalIdentityAssertionService assertionService;

    @Autowired
    private InternalServiceAssertionService serviceAssertionService;

    @MockitoBean
    private InventoryQueryService inventoryQueryService;

    @Test
    void getShowSeatsIsPublicAndDoesNotExposeReservationInternals() throws Exception {
        UUID showId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        UUID seatId = UUID.randomUUID();

        ShowSeatAvailabilityResponse response = new ShowSeatAvailabilityResponse(
                showId,
                eventId,
                screenId,
                Instant.parse("2026-12-25T14:00:00Z"),
                "ACTIVE",
                2,
                1L,
                1L,
                0L,
                List.of(
                        new SeatAvailabilityResponse(seatId, "A1", "A", 1, "REGULAR", new BigDecimal("250.00"), "AVAILABLE"),
                        new SeatAvailabilityResponse(UUID.randomUUID(), "A2", "A", 2, "REGULAR", new BigDecimal("250.00"), "LOCKED")
                )
        );
        when(inventoryQueryService.getShowSeatAvailability(showId)).thenReturn(response);

        mockMvc.perform(get("/api/inventory/shows/{showId}/seats", showId)
                        .header(SecurityHeaders.HEADER_CORRELATION_ID, "trace-public-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.traceId").value("trace-public-1"))
                .andExpect(jsonPath("$.data.showId").value(showId.toString()))
                .andExpect(jsonPath("$.data.totalSeats").value(2))
                .andExpect(jsonPath("$.data.availableSeats").value(1))
                .andExpect(jsonPath("$.data.lockedSeats").value(1))
                .andExpect(jsonPath("$.data.seats[0].seatNumber").value("A1"))
                .andExpect(jsonPath("$.data.seats[0].status").value("AVAILABLE"))
                .andExpect(jsonPath("$.data.seats[1].status").value("LOCKED"))
                .andExpect(content().string(not(containsString("lockedByBookingId"))))
                .andExpect(content().string(not(containsString("activeReservation"))))
                .andExpect(content().string(not(containsString("lockExpiresAt"))));
    }

    @Test
    void cancelledShowAvailabilityReportsZeroAvailableSeats() throws Exception {
        UUID showId = UUID.randomUUID();
        ShowSeatAvailabilityResponse cancelledResponse = new ShowSeatAvailabilityResponse(
                showId,
                UUID.randomUUID(),
                UUID.randomUUID(),
                Instant.parse("2026-12-25T14:00:00Z"),
                "CANCELLED",
                2,
                0L,
                0L,
                0L,
                List.of(
                        new SeatAvailabilityResponse(UUID.randomUUID(), "A1", "A", 1, "REGULAR", new BigDecimal("250.00"), "UNAVAILABLE")
                )
        );
        when(inventoryQueryService.getShowSeatAvailability(showId)).thenReturn(cancelledResponse);

        mockMvc.perform(get("/api/inventory/shows/{showId}/seats", showId))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.status").value("CANCELLED"))
                .andExpect(jsonPath("$.data.availableSeats").value(0))
                .andExpect(jsonPath("$.data.seats[0].status").value("UNAVAILABLE"));
    }

    @Test
    void getShowSeatsMissingShowReturns404() throws Exception {
        UUID showId = UUID.randomUUID();
        when(inventoryQueryService.getShowSeatAvailability(showId))
                .thenThrow(new ResourceNotFoundException("Show inventory not found: " + showId));

        mockMvc.perform(get("/api/inventory/shows/{showId}/seats", showId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.errorCode").value("RESOURCE_NOT_FOUND"));
    }

    @Test
    void getShowSeatsMalformedUuidReturns400() throws Exception {
        mockMvc.perform(get("/api/inventory/shows/not-a-uuid/seats"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("BAD_REQUEST"));
    }

    @Test
    void nonPublicEndpointsRejectUnauthenticatedSpoofedOrUserOnlyAssertions() throws Exception {
        UUID bookingId = UUID.randomUUID();
        String path = "/api/inventory/reservations/" + bookingId;

        // Missing auth -> 401
        mockMvc.perform(get(path))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));

        // Spoofed raw X-Internal-Service + X-User-* headers without signed assertion -> still 401
        mockMvc.perform(get(path)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .header(SecurityHeaders.HEADER_USER_ID, UUID.randomUUID().toString())
                        .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN")
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "admin@screenly.dev"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));

        // Non-GET on public shows path -> requires authentication
        mockMvc.perform(post("/api/inventory/shows/{showId}/seats", UUID.randomUUID()))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));

        // Valid user assertion alone cannot access internal reservation routes -> 403 FORBIDDEN
        String userAssertion = assertionService.sign(UUID.randomUUID(), "ADMIN", "admin@screenly.dev", "GET", path);
        mockMvc.perform(get(path)
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, userAssertion))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.errorCode").value("FORBIDDEN"));
    }

    @Test
    void serviceAssertionsRejectTamperedExpiredMismatchedAndAllowValidOrSchedulerCalls() throws Exception {
        UUID bookingId = UUID.randomUUID();
        String path = "/api/inventory/reservations/" + bookingId;
        String validGet = serviceAssertionService.sign("booking-service", "GET", path);

        // Tampered service assertion -> 401
        mockMvc.perform(get(path)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, validGet + "tampered"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // Mismatched service header vs signed assertion -> 401
        mockMvc.perform(get(path)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "payment-service")
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, validGet))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // Mismatched HTTP method (signed GET sent on POST) -> 401
        mockMvc.perform(post(path)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, validGet))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // Mismatched URI path -> 401
        mockMvc.perform(get("/api/inventory/reservations/" + UUID.randomUUID())
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, validGet))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // Expired service assertion -> 401
        InternalServiceAssertionService pastSigner = new InternalServiceAssertionService(
                SERVICE_SECRET,
                60L,
                15L,
                Clock.fixed(Instant.now().minusSeconds(75), ZoneOffset.UTC)
        );
        String expired = pastSigner.sign("booking-service", "GET", path);
        mockMvc.perform(get(path)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, expired))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // Malformed audit X-User-Id rejected even with valid service assertion -> 401
        mockMvc.perform(get(path)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, validGet)
                        .header(SecurityHeaders.HEADER_USER_ID, "not-a-uuid"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // Valid scheduler-originated request (no user headers) passes security filter -> 404 NOT_FOUND
        mockMvc.perform(get(path)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, validGet))
                .andExpect(status().isNotFound());

        // Valid user-initiated request with audit X-User-Id passes security filter -> 404 NOT_FOUND
        mockMvc.perform(get(path)
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service")
                        .header(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH, validGet)
                        .header(SecurityHeaders.HEADER_USER_ID, UUID.randomUUID().toString()))
                .andExpect(status().isNotFound());
    }
}
