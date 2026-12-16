package com.screenly.booking.client;

import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.security.InternalServiceAssertionService;
import com.screenly.common.security.SecurityHeaders;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class CatalogAndInventoryClientTest {

    private MockRestServiceServer catalogServer;
    private MockRestServiceServer inventoryServer;
    private CatalogClient catalogClient;
    private SeatInventoryClient seatInventoryClient;
    private InternalServiceAssertionService serviceAssertionService;

    @BeforeEach
    void setUp() {
        SecurityContextHolder.clearContext();
        serviceAssertionService = new InternalServiceAssertionService("test-booking-internal-service-secret-min-32-chars!!");

        RestClient.Builder catalogBuilder = RestClient.builder().baseUrl("http://localhost:8082");
        catalogServer = MockRestServiceServer.bindTo(catalogBuilder).build();
        catalogClient = new CatalogClient(catalogBuilder.build());

        RestClient.Builder inventoryBuilder = RestClient.builder().baseUrl("http://localhost:8084");
        inventoryServer = MockRestServiceServer.bindTo(inventoryBuilder).build();
        seatInventoryClient = new SeatInventoryClient(inventoryBuilder.build(), serviceAssertionService, "booking-service");
    }

    @AfterEach
    void tearDown() {
        SecurityContextHolder.clearContext();
    }

    @Test
    void catalogClientShouldParseShowAndMap404And500() {
        UUID showId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID screenId = UUID.randomUUID();
        String json = """
                {
                  "success": true,
                  "message": "ok",
                  "data": {
                    "id": "%s",
                    "eventId": "%s",
                    "eventTitle": "Horizon",
                    "category": "MOVIE",
                    "venueId": "%s",
                    "venueName": "IMAX",
                    "venueAddress": "Rd",
                    "city": "Bengaluru",
                    "screenId": "%s",
                    "screenName": "Audi 1",
                    "showDate": "2026-12-20",
                    "startTime": "2026-12-20T18:00:00Z",
                    "endTime": "2026-12-20T20:00:00Z",
                    "priceMultiplier": 1.25,
                    "basePrice": 250.00,
                    "status": "SCHEDULED"
                  }
                }
                """.formatted(showId, eventId, UUID.randomUUID(), screenId);

        catalogServer.expect(requestTo("http://localhost:8082/api/catalog/shows/" + showId))
                .andExpect(method(HttpMethod.GET))
                .andExpect(header(SecurityHeaders.HEADER_CORRELATION_ID, "corr-cat"))
                .andRespond(withSuccess(json, MediaType.APPLICATION_JSON));

        CatalogShowDto dto = catalogClient.getShow(showId, "corr-cat");
        assertThat(dto.id()).isEqualTo(showId);
        assertThat(dto.priceMultiplier()).isEqualByComparingTo("1.25");

        catalogServer.verify();
        catalogServer.reset();

        catalogServer.expect(requestTo("http://localhost:8082/api/catalog/shows/" + showId))
                .andRespond(withStatus(HttpStatus.NOT_FOUND));
        assertThatThrownBy(() -> catalogClient.getShow(showId, "corr-cat"))
                .isInstanceOf(ResourceNotFoundException.class);
        catalogServer.verify();
        catalogServer.reset();

        catalogServer.expect(requestTo("http://localhost:8082/api/catalog/shows/" + showId))
                .andRespond(withStatus(HttpStatus.INTERNAL_SERVER_ERROR));
        assertThatThrownBy(() -> catalogClient.getShow(showId, "corr-cat"))
                .isInstanceOf(DownstreamServiceException.class);
        catalogServer.verify();
    }

    @Test
    void reserveSeatsShouldSendHeadersAndHandleErrorsCleanly() {
        UUID bookingId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        Instant expires = Instant.parse("2026-12-20T18:05:00Z");

        String responseJson = """
                {
                  "success": true,
                  "message": "Seats reserved",
                  "data": {
                    "bookingId": "%s",
                    "showId": "%s",
                    "status": "RESERVED",
                    "reservedSeats": ["A1", "A2"],
                    "lockExpiresAt": "%s"
                  }
                }
                """.formatted(bookingId, showId, expires);

        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("Idempotency-Key", bookingId.toString()))
                .andExpect(header(SecurityHeaders.HEADER_CORRELATION_ID, "corr-inv"))
                .andRespond(withSuccess(responseJson, MediaType.APPLICATION_JSON));

        SeatReservationResponse res = seatInventoryClient.reserveSeats(
                new SeatReservationRequest(bookingId, showId, List.of("A1", "A2"), 300),
                bookingId.toString(),
                "corr-inv"
        );
        assertThat(res.status()).isEqualTo("RESERVED");
        assertThat(res.lockExpiresAt()).isEqualTo(expires);
        inventoryServer.verify();
        inventoryServer.reset();

        // 409 Conflict
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations"))
                .andRespond(withStatus(HttpStatus.CONFLICT));
        assertThatThrownBy(() -> seatInventoryClient.reserveSeats(
                new SeatReservationRequest(bookingId, showId, List.of("A1"), 300),
                bookingId.toString(), "corr-inv"))
                .isInstanceOf(ConflictException.class);
        inventoryServer.verify();
        inventoryServer.reset();

        // 400 Bad Request
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations"))
                .andRespond(withStatus(HttpStatus.BAD_REQUEST));
        assertThatThrownBy(() -> seatInventoryClient.reserveSeats(
                new SeatReservationRequest(bookingId, showId, List.of("A1"), 300),
                bookingId.toString(), "corr-inv"))
                .isInstanceOf(BadRequestException.class);
        inventoryServer.verify();
        inventoryServer.reset();

        // 503 Server Error
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations"))
                .andRespond(withStatus(HttpStatus.SERVICE_UNAVAILABLE));
        assertThatThrownBy(() -> seatInventoryClient.reserveSeats(
                new SeatReservationRequest(bookingId, showId, List.of("A1"), 300),
                bookingId.toString(), "corr-inv"))
                .isInstanceOf(DownstreamServiceException.class);
        inventoryServer.verify();
        inventoryServer.reset();

        // Timeout reports ambiguous outcome distinctly
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations"))
                .andRespond(request -> {
                    throw new ResourceAccessException("I/O error on POST", new SocketTimeoutException("Read timed out"));
                });
        assertThatThrownBy(() -> seatInventoryClient.reserveSeats(
                new SeatReservationRequest(bookingId, showId, List.of("A1"), 300),
                bookingId.toString(), "corr-inv"))
                .isInstanceOf(DownstreamServiceException.class)
                .hasMessageContaining("ambiguous");
        inventoryServer.verify();
        inventoryServer.reset();

        // Connection failure
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations"))
                .andRespond(request -> {
                    throw new ResourceAccessException("I/O error on POST", new ConnectException("Connection refused"));
                });
        assertThatThrownBy(() -> seatInventoryClient.reserveSeats(
                new SeatReservationRequest(bookingId, showId, List.of("A1"), 300),
                bookingId.toString(), "corr-inv"))
                .isInstanceOf(DownstreamServiceException.class)
                .hasMessageContaining("unreachable");
        inventoryServer.verify();
    }

    @Test
    void lookupReservationShouldParseAllKnownStatesMap404AndRejectMalformedPayloads() {
        UUID bookingId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        Instant expires = Instant.parse("2026-12-20T18:05:00Z");

        for (InventoryReservationStatus status : List.of(
                InventoryReservationStatus.RESERVED,
                InventoryReservationStatus.RELEASED,
                InventoryReservationStatus.EXPIRED,
                InventoryReservationStatus.CONFIRMED)) {
            inventoryServer.reset();
            String json = """
                    {
                      "success": true,
                      "data": {
                        "bookingId": "%s",
                        "showId": "%s",
                        "status": "%s",
                        "reservedSeats": ["B1"],
                        "lockExpiresAt": %s
                      }
                    }
                    """.formatted(
                    bookingId,
                    showId,
                    status.name(),
                    status == InventoryReservationStatus.RESERVED ? "\"" + expires + "\"" : "null"
            );

            inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations/" + bookingId))
                    .andExpect(method(HttpMethod.GET))
                    .andExpect(header(SecurityHeaders.HEADER_CORRELATION_ID, "corr-lookup"))
                    .andRespond(withSuccess(json, MediaType.APPLICATION_JSON));

            SeatReservationLookupResult result = seatInventoryClient.getReservationStatus(bookingId, "corr-lookup");
            assertThat(result.isFound()).isTrue();
            assertThat(result.bookingId()).isEqualTo(bookingId);
            assertThat(result.showId()).isEqualTo(showId);
            assertThat(result.status()).isEqualTo(status);
            assertThat(result.reservedSeats()).containsExactly("B1");
            inventoryServer.verify();
        }

        // 404 -> distinct NOT_FOUND
        inventoryServer.reset();
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations/" + bookingId))
                .andRespond(withStatus(HttpStatus.NOT_FOUND));
        SeatReservationLookupResult notFound = seatInventoryClient.getReservationStatus(bookingId, "corr-lookup");
        assertThat(notFound.isFound()).isFalse();
        assertThat(notFound.status()).isEqualTo(InventoryReservationStatus.NOT_FOUND);
        inventoryServer.verify();

        // Unknown remote status -> DownstreamServiceException
        inventoryServer.reset();
        String unknownStatusJson = """
                {
                  "success": true,
                  "data": {
                    "bookingId": "%s",
                    "showId": "%s",
                    "status": "SOMETHING_WEIRD",
                    "reservedSeats": ["B1"]
                  }
                }
                """.formatted(bookingId, showId);
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations/" + bookingId))
                .andRespond(withSuccess(unknownStatusJson, MediaType.APPLICATION_JSON));
        assertThatThrownBy(() -> seatInventoryClient.getReservationStatus(bookingId, "corr-lookup"))
                .isInstanceOf(DownstreamServiceException.class)
                .hasMessageContaining("invalid reservation status");
        inventoryServer.verify();

        // RESERVED without lockExpiresAt -> DownstreamServiceException
        inventoryServer.reset();
        String missingExpiryJson = """
                {
                  "success": true,
                  "data": {
                    "bookingId": "%s",
                    "showId": "%s",
                    "status": "RESERVED",
                    "reservedSeats": ["B1"]
                  }
                }
                """.formatted(bookingId, showId);
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations/" + bookingId))
                .andRespond(withSuccess(missingExpiryJson, MediaType.APPLICATION_JSON));
        assertThatThrownBy(() -> seatInventoryClient.getReservationStatus(bookingId, "corr-lookup"))
                .isInstanceOf(DownstreamServiceException.class)
                .hasMessageContaining("lockExpiresAt");
        inventoryServer.verify();

        // Mismatched bookingId -> DownstreamServiceException
        inventoryServer.reset();
        String mismatchedIdJson = """
                {
                  "success": true,
                  "data": {
                    "bookingId": "%s",
                    "showId": "%s",
                    "status": "CONFIRMED",
                    "reservedSeats": ["B1"]
                  }
                }
                """.formatted(UUID.randomUUID(), showId);
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations/" + bookingId))
                .andRespond(withSuccess(mismatchedIdJson, MediaType.APPLICATION_JSON));
        assertThatThrownBy(() -> seatInventoryClient.getReservationStatus(bookingId, "corr-lookup"))
                .isInstanceOf(DownstreamServiceException.class)
                .hasMessageContaining("mismatched bookingId");
        inventoryServer.verify();

        // Malformed JSON -> DownstreamServiceException
        inventoryServer.reset();
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations/" + bookingId))
                .andRespond(withSuccess("{broken-json", MediaType.APPLICATION_JSON));
        assertThatThrownBy(() -> seatInventoryClient.getReservationStatus(bookingId, "corr-lookup"))
                .isInstanceOf(DownstreamServiceException.class);
        inventoryServer.verify();

        // 500 -> DownstreamServiceException (never confused with NOT_FOUND)
        inventoryServer.reset();
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations/" + bookingId))
                .andRespond(withStatus(HttpStatus.INTERNAL_SERVER_ERROR));
        assertThatThrownBy(() -> seatInventoryClient.getReservationStatus(bookingId, "corr-lookup"))
                .isInstanceOf(DownstreamServiceException.class);
        inventoryServer.verify();
    }

    @Test
    void releaseSeatsShouldDistinguishReleasedAbsentConflictAndInfraErrors() {
        UUID bookingId = UUID.randomUUID();
        String releaseUri = "http://localhost:8084/api/inventory/reservations/" + bookingId + "/release";

        // 200 OK -> RELEASED
        inventoryServer.expect(requestTo(releaseUri))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("Idempotency-Key", "release-" + bookingId))
                .andExpect(header(SecurityHeaders.HEADER_CORRELATION_ID, "corr-rel"))
                .andRespond(withSuccess("{\"success\":true}", MediaType.APPLICATION_JSON));
        assertThat(seatInventoryClient.releaseSeatsWithOutcome(
                bookingId, "User cancelled", "release-" + bookingId, "corr-rel"))
                .isEqualTo(SeatReleaseOutcome.RELEASED);
        inventoryServer.verify();
        inventoryServer.reset();

        // 404 Not Found -> ALREADY_ABSENT
        inventoryServer.expect(requestTo(releaseUri))
                .andRespond(withStatus(HttpStatus.NOT_FOUND));
        assertThat(seatInventoryClient.releaseSeatsWithOutcome(
                bookingId, "Already expired", "release-" + bookingId, "corr-rel"))
                .isEqualTo(SeatReleaseOutcome.ALREADY_ABSENT);
        inventoryServer.verify();
        inventoryServer.reset();

        // 409 Conflict -> permanently confirmed ConflictException
        inventoryServer.expect(requestTo(releaseUri))
                .andRespond(withStatus(HttpStatus.CONFLICT));
        assertThatThrownBy(() -> seatInventoryClient.releaseSeatsWithOutcome(
                bookingId, "Late release", "release-" + bookingId, "corr-rel"))
                .isInstanceOf(ConflictException.class)
                .hasMessageContaining("permanently confirmed");
        inventoryServer.verify();
        inventoryServer.reset();

        // 400 Bad Request -> BadRequestException
        inventoryServer.expect(requestTo(releaseUri))
                .andRespond(withStatus(HttpStatus.BAD_REQUEST));
        assertThatThrownBy(() -> seatInventoryClient.releaseSeatsWithOutcome(
                bookingId, "Invalid", "release-" + bookingId, "corr-rel"))
                .isInstanceOf(BadRequestException.class);
        inventoryServer.verify();
        inventoryServer.reset();

        // 503 Server Error -> retryable DownstreamServiceException
        inventoryServer.expect(requestTo(releaseUri))
                .andRespond(withStatus(HttpStatus.SERVICE_UNAVAILABLE));
        assertThatThrownBy(() -> seatInventoryClient.releaseSeatsWithOutcome(
                bookingId, "Retryable", "release-" + bookingId, "corr-rel"))
                .isInstanceOf(DownstreamServiceException.class);
        inventoryServer.verify();
        inventoryServer.reset();

        // Timeout / connection failure -> retryable DownstreamServiceException
        inventoryServer.expect(requestTo(releaseUri))
                .andRespond(request -> {
                    throw new ResourceAccessException("I/O error on POST", new SocketTimeoutException("Read timed out"));
                });
        assertThatThrownBy(() -> seatInventoryClient.releaseSeatsWithOutcome(
                bookingId, "Timeout", "release-" + bookingId, "corr-rel"))
                .isInstanceOf(DownstreamServiceException.class)
                .hasMessageContaining("ambiguous");
        inventoryServer.verify();
        inventoryServer.reset();

        // Compatibility void method preserves behavior
        inventoryServer.expect(requestTo(releaseUri))
                .andExpect(header("Idempotency-Key", "cancel-" + bookingId))
                .andExpect(header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service"))
                .andExpect(request -> {
                    String assertion = request.getHeaders().getFirst(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH);
                    assertThat(serviceAssertionService.verify(assertion, "POST", "/api/inventory/reservations/" + bookingId + "/release")
                            .serviceName()).isEqualTo("booking-service");
                    assertThat(request.getHeaders().containsKey(SecurityHeaders.HEADER_USER_ID)).isFalse();
                })
                .andRespond(withSuccess("{\"success\":true}", MediaType.APPLICATION_JSON));
        seatInventoryClient.releaseSeats(bookingId, "Cancel", "cancel-" + bookingId, "corr-rel");
        inventoryServer.verify();
    }

    @Test
    void seatInventoryClientShouldSignServiceAssertionsForBothRequestScopedAndSchedulerCalls() {
        UUID bookingId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        UUID userId = UUID.randomUUID();

        // 1. Authenticated synchronous request preserves audit X-User-Id alongside valid service assertion
        SecurityContextHolder.getContext().setAuthentication(
                new UsernamePasswordAuthenticationToken(userId.toString(), null, List.of())
        );
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service"))
                .andExpect(header(SecurityHeaders.HEADER_USER_ID, userId.toString()))
                .andExpect(request -> {
                    String signed = request.getHeaders().getFirst(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH);
                    assertThat(serviceAssertionService.verify(signed, "POST", "/api/inventory/reservations").serviceName())
                            .isEqualTo("booking-service");
                })
                .andRespond(withSuccess("""
                        {"success":true,"data":{"bookingId":"%s","showId":"%s","status":"RESERVED","reservedSeats":["A1"],"lockExpiresAt":"2026-12-16T12:00:00Z"}}
                        """.formatted(bookingId, showId), MediaType.APPLICATION_JSON));

        seatInventoryClient.reserveSeats(
                new SeatReservationRequest(bookingId, showId, List.of("A1"), 300),
                bookingId.toString(),
                "corr-sync"
        );
        inventoryServer.verify();
        inventoryServer.reset();

        // 2. Background scheduler call (no SecurityContext) signs service assertion without fabricating user headers
        SecurityContextHolder.clearContext();
        inventoryServer.expect(requestTo("http://localhost:8084/api/inventory/reservations/" + bookingId))
                .andExpect(method(HttpMethod.GET))
                .andExpect(header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service"))
                .andExpect(request -> {
                    assertThat(request.getHeaders().containsKey(SecurityHeaders.HEADER_USER_ID)).isFalse();
                    String signed = request.getHeaders().getFirst(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH);
                    assertThat(serviceAssertionService.verify(signed, "GET", "/api/inventory/reservations/" + bookingId).serviceName())
                            .isEqualTo("booking-service");
                })
                .andRespond(withSuccess("""
                        {"success":true,"data":{"bookingId":"%s","showId":"%s","status":"RESERVED","reservedSeats":["A1"],"lockExpiresAt":"2026-12-16T12:00:00Z"}}
                        """.formatted(bookingId, showId), MediaType.APPLICATION_JSON));

        seatInventoryClient.getReservationStatus(bookingId, "corr-sched");
        inventoryServer.verify();
    }

    @Test
    void confirmSeatsShouldSignServiceAssertionHandleConfirmed409404400AndTransientErrors() {
        UUID bookingId = UUID.randomUUID();
        UUID showId = UUID.randomUUID();
        String confirmUri = "http://localhost:8084/api/inventory/reservations/" + bookingId + "/confirm";

        inventoryServer.expect(requestTo(confirmUri))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header("Idempotency-Key", "confirm-" + bookingId))
                .andExpect(header(SecurityHeaders.HEADER_INTERNAL_SERVICE_NAME, "booking-service"))
                .andExpect(request -> {
                    String signed = request.getHeaders().getFirst(SecurityHeaders.HEADER_INTERNAL_SERVICE_AUTH);
                    assertThat(serviceAssertionService.verify(
                            signed, "POST", "/api/inventory/reservations/" + bookingId + "/confirm")
                            .serviceName()).isEqualTo("booking-service");
                })
                .andRespond(withSuccess("""
                        {"success":true,"data":{"bookingId":"%s","showId":"%s","status":"CONFIRMED","reservedSeats":["A1"],"lockExpiresAt":"2026-12-16T12:00:00Z"}}
                        """.formatted(bookingId, showId), MediaType.APPLICATION_JSON));

        SeatReservationResponse confirmed = seatInventoryClient.confirmSeats(
                bookingId, "TXN-123", "confirm-" + bookingId, "corr-conf");
        assertThat(confirmed.status()).isEqualTo("CONFIRMED");
        inventoryServer.verify();
        inventoryServer.reset();

        // 409 Conflict -> preserves specific errorCode (RESERVATION_EXPIRED vs RESERVATION_RELEASED)
        inventoryServer.expect(requestTo(confirmUri))
                .andRespond(withStatus(HttpStatus.CONFLICT)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body("{\"errorCode\":\"RESERVATION_EXPIRED\",\"message\":\"Expired\"}"));
        assertThatThrownBy(() -> seatInventoryClient.confirmSeats(bookingId, "TXN-123", "k", "c"))
                .isInstanceOf(ConflictException.class)
                .satisfies(ex -> assertThat(((ConflictException) ex).getErrorCode()).isEqualTo("RESERVATION_EXPIRED"));
        inventoryServer.verify();
        inventoryServer.reset();

        inventoryServer.expect(requestTo(confirmUri))
                .andRespond(withStatus(HttpStatus.CONFLICT)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body("{\"errorCode\":\"RESERVATION_RELEASED\",\"message\":\"Released\"}"));
        assertThatThrownBy(() -> seatInventoryClient.confirmSeats(bookingId, "TXN-123", "k", "c"))
                .isInstanceOf(ConflictException.class)
                .satisfies(ex -> assertThat(((ConflictException) ex).getErrorCode()).isEqualTo("RESERVATION_RELEASED"));
        inventoryServer.verify();
        inventoryServer.reset();

        // 404 Not Found
        inventoryServer.expect(requestTo(confirmUri))
                .andRespond(withStatus(HttpStatus.NOT_FOUND));
        assertThatThrownBy(() -> seatInventoryClient.confirmSeats(bookingId, "TXN-123", "k", "c"))
                .isInstanceOf(ResourceNotFoundException.class);
        inventoryServer.verify();
        inventoryServer.reset();

        // 503 -> retryable DownstreamServiceException
        inventoryServer.expect(requestTo(confirmUri))
                .andRespond(withStatus(HttpStatus.SERVICE_UNAVAILABLE));
        assertThatThrownBy(() -> seatInventoryClient.confirmSeats(bookingId, "TXN-123", "k", "c"))
                .isInstanceOf(DownstreamServiceException.class);
        inventoryServer.verify();
    }
}
