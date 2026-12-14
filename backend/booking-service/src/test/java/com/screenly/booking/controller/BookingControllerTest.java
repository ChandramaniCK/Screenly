package com.screenly.booking.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.screenly.booking.config.InternalAuthConfig;
import com.screenly.booking.config.SecurityConfig;
import com.screenly.booking.dto.request.CreateBookingRequest;
import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.dto.response.BookingSeatResponse;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.booking.service.BookingService;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ForbiddenException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.exception.TooManyRequestsException;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.SecurityHeaders;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.UUID;

import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = BookingController.class)
@Import({SecurityConfig.class, InternalAuthConfig.class})
@TestPropertySource(properties = {
        "screenly.internal-auth.secret=test-controller-internal-auth-secret-minimum-32-chars!!",
        "screenly.internal-auth.max-age-seconds=60"
})
class BookingControllerTest {

    private static final String TEST_SECRET = "test-controller-internal-auth-secret-minimum-32-chars!!";

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private InternalIdentityAssertionService assertionService;

    @MockitoBean
    private BookingService bookingService;

    @Test
    void endpointsShouldRejectMissingForgedExpiredAndSpoofedAssertions() throws Exception {
        UUID userId = UUID.randomUUID();
        String payload = "{\"showId\":\"" + UUID.randomUUID() + "\",\"seatNumbers\":[\"A1\"]}";

        // 1. Missing X-Internal-Auth even with spoofed X-User-* ADMIN headers -> 401
        mockMvc.perform(post("/api/bookings")
                        .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "spoof@screenly.dev")
                        .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));

        mockMvc.perform(get("/api/bookings"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("UNAUTHORIZED"));

        // 2. Forged signature -> 401 INVALID_INTERNAL_AUTH
        String validToken = assertionService.sign(userId, "USER", "user@screenly.dev", "POST", "/api/bookings");
        mockMvc.perform(post("/api/bookings")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, validToken + "tamper")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // 3. Expired assertion -> 401 INVALID_INTERNAL_AUTH
        InternalIdentityAssertionService expiredSigner = new InternalIdentityAssertionService(
                TEST_SECRET, 60L, 15L, Clock.fixed(Instant.now().minusSeconds(120), ZoneOffset.UTC)
        );
        String expiredToken = expiredSigner.sign(userId, "USER", "user@screenly.dev", "GET", "/api/bookings");
        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, expiredToken))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // 4. Malformed assertion & mismatched path/method replay -> 401 INVALID_INTERNAL_AUTH
        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, "not.a.valid.assertion"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, validToken))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // 5. Mismatched / invalid UUID / oversized email in forwarded headers alongside valid assertion -> 401
        String getBookingsToken = assertionService.sign(userId, "USER", "user@screenly.dev", "GET", "/api/bookings");
        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, getBookingsToken)
                        .header(SecurityHeaders.HEADER_USER_ID, "not-a-uuid"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, getBookingsToken)
                        .header(SecurityHeaders.HEADER_USER_ROLE, "ADMIN"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, getBookingsToken)
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "a".repeat(150) + "@screenly.dev"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        // Mismatched valid-UUID X-User-Id and valid-format X-User-Email alongside valid assertion -> 401
        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, getBookingsToken)
                        .header(SecurityHeaders.HEADER_USER_ID, UUID.randomUUID().toString()))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));

        mockMvc.perform(get("/api/bookings")
                        .header(SecurityHeaders.HEADER_INTERNAL_AUTH, getBookingsToken)
                        .header(SecurityHeaders.HEADER_USER_EMAIL, "other-valid@screenly.dev"))
                .andExpect(status().isUnauthorized())
                .andExpect(jsonPath("$.errorCode").value("INVALID_INTERNAL_AUTH"));
    }

    @Test
    void createBookingShouldValidateAndReturn201OnSuccessAnd200OnReplay() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();

        CreateBookingRequest invalid = new CreateBookingRequest(null, List.of());
        mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "USER", "user@screenly.dev", "POST", "/api/bookings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(invalid)))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.validationErrors.showId").exists())
                .andExpect(jsonPath("$.validationErrors.seatNumbers").exists());

        // Seat array element validation (blank element, >10 seats, >16 char seat)
        for (List<String> invalidSeats : List.of(
                List.of(""),
                List.of("S1", "S2", "S3", "S4", "S5", "S6", "S7", "S8", "S9", "S10", "S11"),
                List.of("SEAT-NUMBER-TOO-LONG-123")
        )) {
            mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "USER", "user@screenly.dev", "POST", "/api/bookings")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(new CreateBookingRequest(showId, invalidSeats))))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));
        }

        BookingResponse created = sampleResponse(bookingId, userId, showId, BookingStatus.AWAITING_PAYMENT);
        when(bookingService.createBooking(any(CreateBookingRequest.class), eq(userId), eq("user@screenly.dev"), eq("idem-1"), any()))
                .thenReturn(new BookingService.CreateBookingResult(created, false))
                .thenReturn(new BookingService.CreateBookingResult(created, true));

        mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "  role_user ", "user@screenly.dev", "POST", "/api/bookings")
                        .header("Idempotency-Key", "idem-1")
                        .header(SecurityHeaders.HEADER_CORRELATION_ID, "valid-corr_1")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new CreateBookingRequest(showId, List.of("A1")))))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.traceId").value("valid-corr_1"))
                .andExpect(jsonPath("$.data.status").value("AWAITING_PAYMENT"))
                .andExpect(jsonPath("$.data.bookingReference").value("SCR-20261214-ABCD1234"));

        // Disallowed/oversized correlation ID is sanitized and never propagated
        mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "USER", "user@screenly.dev", "POST", "/api/bookings")
                        .header("Idempotency-Key", "idem-1")
                        .header(SecurityHeaders.HEADER_CORRELATION_ID, "bad;corr$injected")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(new CreateBookingRequest(showId, List.of("A1")))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.success").value(true))
                .andExpect(jsonPath("$.traceId", notNullValue()))
                .andExpect(jsonPath("$.data.id").value(bookingId.toString()));
    }

    @Test
    void endpointsShouldReturnConsistentErrorContractsAcrossAllStatusCodes() throws Exception {
        UUID userId = UUID.randomUUID();
        UUID bookingId = UUID.randomUUID();
        BookingResponse response = sampleResponse(bookingId, userId, UUID.randomUUID(), BookingStatus.AWAITING_PAYMENT);

        when(bookingService.listUserBookings(userId, 0, 20))
                .thenReturn(new PageResponse<>(List.of(response), 0, 20, 1, 1, true));
        when(bookingService.listUserBookings(userId, 0, 20, "totalAmount", "asc"))
                .thenReturn(new PageResponse<>(List.of(response), 0, 20, 1, 1, true));
        when(bookingService.listUserBookings(userId, 0, 20, "unknown", "desc"))
                .thenThrow(new BadRequestException("INVALID_SORT", "Unsupported sort field"));
        when(bookingService.getBookingById(bookingId, userId, false))
                .thenThrow(new ForbiddenException("Access denied"));
        when(bookingService.getBookingByReference("SCR-MISSING", userId, true))
                .thenThrow(new ResourceNotFoundException("Booking not found"));
        when(bookingService.cancelBooking(eq(bookingId), any(), eq(userId), eq(false), any()))
                .thenThrow(new ConflictException("BOOKING_ALREADY_CONFIRMED", "Confirmed bookings cannot be cancelled"));

        // 200 GET list (default & sorted)
        mockMvc.perform(withGatewayAuth(get("/api/bookings"), userId, "USER", "user@screenly.dev", "GET", "/api/bookings"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.totalElements").value(1));

        mockMvc.perform(withGatewayAuth(get("/api/bookings?sortBy=totalAmount&sortDir=asc"), userId, "USER", "user@screenly.dev", "GET", "/api/bookings"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.totalElements").value(1));

        // 400 validation on negative page, zero/oversized size, invalid sort, invalid references, malformed UUID, malformed JSON
        mockMvc.perform(withGatewayAuth(get("/api/bookings?page=-1&size=99"), userId, "USER", "user@screenly.dev", "GET", "/api/bookings"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400))
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.timestamp").exists());

        mockMvc.perform(withGatewayAuth(get("/api/bookings?size=0"), userId, "USER", "user@screenly.dev", "GET", "/api/bookings"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        mockMvc.perform(withGatewayAuth(get("/api/bookings?sortBy=unknown"), userId, "USER", "user@screenly.dev", "GET", "/api/bookings"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("INVALID_SORT"));

        for (String invalidRef : List.of("/api/bookings/reference/bad$ref!", "/api/bookings/reference/---", "/api/bookings/reference/" + "A".repeat(33))) {
            mockMvc.perform(withGatewayAuth(get(invalidRef), userId, "USER", "user@screenly.dev", "GET", invalidRef))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));
        }

        String badUuidPath = "/api/bookings/not-a-uuid";
        mockMvc.perform(withGatewayAuth(get(badUuidPath), userId, "USER", "user@screenly.dev", "GET", badUuidPath))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("BAD_REQUEST"));

        mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "USER", "user@screenly.dev", "POST", "/api/bookings")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{broken-json"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("BAD_REQUEST"));

        // 403 Forbidden + sanitized CRLF traceId dropped
        String byIdPath = "/api/bookings/" + bookingId;
        mockMvc.perform(withGatewayAuth(get(byIdPath), userId, "USER", "user@screenly.dev", "GET", byIdPath)
                        .header(SecurityHeaders.HEADER_CORRELATION_ID, "a".repeat(129)))
                .andExpect(status().isForbidden())
                .andExpect(jsonPath("$.status").value(403))
                .andExpect(jsonPath("$.errorCode").value("FORBIDDEN"))
                .andExpect(jsonPath("$.traceId").doesNotExist());

        // 404 via ADMIN role normalization ("role_admin ") and NoResourceFoundException
        String missingRefPath = "/api/bookings/reference/SCR-MISSING";
        mockMvc.perform(withGatewayAuth(get(missingRefPath), userId, " role_admin ", "admin@screenly.dev", "GET", missingRefPath))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.errorCode").value("RESOURCE_NOT_FOUND"));

        String unknownPath = "/api/bookings/unknown/extra/segment";
        mockMvc.perform(withGatewayAuth(get(unknownPath), userId, "USER", "user@screenly.dev", "GET", unknownPath))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.errorCode").value("NOT_FOUND"));

        // 405 Method Not Allowed
        mockMvc.perform(withGatewayAuth(delete("/api/bookings"), userId, "USER", "user@screenly.dev", "DELETE", "/api/bookings"))
                .andExpect(status().isMethodNotAllowed())
                .andExpect(jsonPath("$.status").value(405))
                .andExpect(jsonPath("$.errorCode").value("METHOD_NOT_ALLOWED"));

        // 409 Conflict (business, optimistic lock, data integrity) & oversized cancel reason 400
        String cancelPath = "/api/bookings/" + bookingId + "/cancel";
        mockMvc.perform(withGatewayAuth(post(cancelPath), userId, "USER", "user@screenly.dev", "POST", cancelPath)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"reason\":\"" + "r".repeat(256) + "\"}"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errorCode").value("VALIDATION_FAILED"));

        mockMvc.perform(withGatewayAuth(post(cancelPath), userId, "USER", "user@screenly.dev", "POST", cancelPath))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("BOOKING_ALREADY_CONFIRMED"));

        UUID showId = UUID.randomUUID();
        when(bookingService.createBooking(any(), eq(userId), eq("user@screenly.dev"), eq("opt-lock"), any()))
                .thenThrow(new OptimisticLockingFailureException("stale"))
                .thenThrow(new DataIntegrityViolationException("uk_booking_reference violation sql details"))
                .thenThrow(new TooManyRequestsException("ACTIVE_BOOKING_LIMIT_EXCEEDED", "Limit reached"))
                .thenThrow(new DownstreamServiceException("Catalog unavailable"))
                .thenThrow(new RuntimeException("Internal DB hostname leaked"));

        String validReq = objectMapper.writeValueAsString(new CreateBookingRequest(showId, List.of("A1")));
        mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "USER", "user@screenly.dev", "POST", "/api/bookings")
                        .header("Idempotency-Key", "opt-lock")
                        .contentType(MediaType.APPLICATION_JSON).content(validReq))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("CONCURRENT_MODIFICATION"));

        mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "USER", "user@screenly.dev", "POST", "/api/bookings")
                        .header("Idempotency-Key", "opt-lock")
                        .contentType(MediaType.APPLICATION_JSON).content(validReq))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("DATA_CONFLICT"))
                .andExpect(jsonPath("$.message").value("Booking request conflicts with existing data"));

        // 429 Too Many Requests
        mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "USER", "user@screenly.dev", "POST", "/api/bookings")
                        .header("Idempotency-Key", "opt-lock")
                        .contentType(MediaType.APPLICATION_JSON).content(validReq))
                .andExpect(status().isTooManyRequests())
                .andExpect(jsonPath("$.status").value(429))
                .andExpect(jsonPath("$.errorCode").value("ACTIVE_BOOKING_LIMIT_EXCEEDED"));

        // 503 Service Unavailable
        mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "USER", "user@screenly.dev", "POST", "/api/bookings")
                        .header("Idempotency-Key", "opt-lock")
                        .contentType(MediaType.APPLICATION_JSON).content(validReq))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.status").value(503))
                .andExpect(jsonPath("$.errorCode").value("SERVICE_UNAVAILABLE"));

        // 500 Safe Unexpected Error (never leaks internal details)
        mockMvc.perform(withGatewayAuth(post("/api/bookings"), userId, "USER", "user@screenly.dev", "POST", "/api/bookings")
                        .header("Idempotency-Key", "opt-lock")
                        .contentType(MediaType.APPLICATION_JSON).content(validReq))
                .andExpect(status().isInternalServerError())
                .andExpect(jsonPath("$.status").value(500))
                .andExpect(jsonPath("$.errorCode").value("INTERNAL_SERVER_ERROR"))
                .andExpect(jsonPath("$.message").value("An unexpected error occurred"));
    }

    private MockHttpServletRequestBuilder withGatewayAuth(
            MockHttpServletRequestBuilder builder,
            UUID userId,
            String role,
            String email,
            String method,
            String path
    ) {
        String token = assertionService.sign(userId, role, email, method, path);
        return builder
                .header(SecurityHeaders.HEADER_USER_ID, userId.toString())
                .header(SecurityHeaders.HEADER_USER_ROLE, role)
                .header(SecurityHeaders.HEADER_USER_EMAIL, email)
                .header(SecurityHeaders.HEADER_INTERNAL_AUTH, token);
    }

    private BookingResponse sampleResponse(UUID bookingId, UUID userId, UUID showId, BookingStatus status) {
        return new BookingResponse(
                bookingId, "SCR-20261214-ABCD1234", userId, "user@screenly.dev",
                showId, UUID.randomUUID(), "Horizon of Stars", "Grand IMAX", "Audi 1",
                Instant.now().plusSeconds(7200), new BigDecimal("250.00"), "INR", status,
                null, null, Instant.now().plusSeconds(300), null, null, Instant.now(), Instant.now(),
                List.of(new BookingSeatResponse(UUID.randomUUID(), "A1", "REGULAR", new BigDecimal("250.00")))
        );
    }
}
