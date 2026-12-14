package com.screenly.booking.client;

import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.common.dto.ApiResponse;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.security.SecurityHeaders;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientException;

import java.net.SocketTimeoutException;
import java.util.List;
import java.util.UUID;

/**
 * HTTP client coordinating temporary seat reservations, status lookups, and idempotent releases
 * with seat-inventory-service outside database transactions.
 */
@Slf4j
@Component
public class SeatInventoryClient {

    private static final String HEADER_IDEMPOTENCY_KEY = "Idempotency-Key";
    private static final ParameterizedTypeReference<ApiResponse<SeatReservationResponse>> RESERVATION_RESPONSE_TYPE =
            new ParameterizedTypeReference<>() {};
    private static final ParameterizedTypeReference<ApiResponse<Void>> VOID_RESPONSE_TYPE =
            new ParameterizedTypeReference<>() {};

    private final RestClient inventoryRestClient;

    public SeatInventoryClient(@Qualifier("inventoryRestClient") RestClient inventoryRestClient) {
        this.inventoryRestClient = inventoryRestClient;
    }

    public SeatReservationResponse reserveSeats(
            SeatReservationRequest request,
            String idempotencyKey,
            String correlationId
    ) {
        validateReservationRequest(request);
        try {
            ApiResponse<SeatReservationResponse> response = inventoryRestClient.post()
                    .uri("/api/inventory/reservations")
                    .contentType(MediaType.APPLICATION_JSON)
                    .headers(headers -> applyHeaders(headers, idempotencyKey, correlationId))
                    .body(request)
                    .retrieve()
                    .body(RESERVATION_RESPONSE_TYPE);

            if (response == null || !response.success() || response.data() == null) {
                throw new DownstreamServiceException("Seat Inventory returned an empty reservation response");
            }
            SeatReservationResponse data = response.data();
            validateReservationPayload(request.bookingId(), data, true);
            return data;
        } catch (HttpClientErrorException ex) {
            if (ex.getStatusCode() == HttpStatus.CONFLICT) {
                throw new ConflictException("SEATS_UNAVAILABLE", "One or more requested seats are no longer available");
            }
            if (ex.getStatusCode() == HttpStatus.NOT_FOUND) {
                throw new ResourceNotFoundException("Show inventory not found for show: " + request.showId());
            }
            if (ex.getStatusCode() == HttpStatus.BAD_REQUEST) {
                throw new BadRequestException("INVALID_SEAT_REQUEST", "Invalid seat reservation request");
            }
            log.warn("Seat Inventory returned client error {} during reserve for booking {}",
                    ex.getStatusCode(), request.bookingId());
            throw new DownstreamServiceException("Seat Inventory rejected reservation request", ex);
        } catch (HttpServerErrorException ex) {
            log.error("Seat Inventory server error {} during reserve for booking {}",
                    ex.getStatusCode(), request.bookingId());
            throw new DownstreamServiceException("Seat Inventory server error during reservation", ex);
        } catch (ResourceAccessException ex) {
            throw mapResourceAccessException("reserve", request.bookingId(), ex);
        } catch (RestClientException ex) {
            log.error("Seat Inventory reservation response error for booking {}: {}",
                    request.bookingId(), ex.getMessage());
            throw new DownstreamServiceException("Seat Inventory reservation failed due to invalid response", ex);
        }
    }

    /**
     * Queries current seat reservation status for a booking.
     * HTTP 404 returns {@link SeatReservationLookupResult#notFound(UUID)} distinctly from infrastructure errors.
     */
    public SeatReservationLookupResult getReservationStatus(UUID bookingId, String correlationId) {
        if (bookingId == null) {
            throw new BadRequestException("INVALID_BOOKING_ID", "Booking ID is required for reservation lookup");
        }
        try {
            ApiResponse<SeatReservationResponse> response = inventoryRestClient.get()
                    .uri("/api/inventory/reservations/{bookingId}", bookingId)
                    .headers(headers -> applyHeaders(headers, null, correlationId))
                    .retrieve()
                    .body(RESERVATION_RESPONSE_TYPE);

            if (response == null || !response.success() || response.data() == null) {
                throw new DownstreamServiceException("Seat Inventory returned an empty reservation lookup response");
            }
            SeatReservationResponse data = response.data();
            InventoryReservationStatus parsedStatus = validateLookupPayload(bookingId, data);
            List<String> seats = data.reservedSeats() != null ? List.copyOf(data.reservedSeats()) : List.of();
            return new SeatReservationLookupResult(
                    data.bookingId(),
                    data.showId(),
                    parsedStatus,
                    seats,
                    data.lockExpiresAt()
            );
        } catch (HttpClientErrorException ex) {
            if (ex.getStatusCode() == HttpStatus.NOT_FOUND) {
                return SeatReservationLookupResult.notFound(bookingId);
            }
            if (ex.getStatusCode() == HttpStatus.BAD_REQUEST) {
                throw new BadRequestException("INVALID_RESERVATION_LOOKUP", "Invalid reservation lookup request");
            }
            if (ex.getStatusCode() == HttpStatus.CONFLICT) {
                throw new ConflictException("RESERVATION_LOOKUP_CONFLICT", "Reservation lookup returned conflict");
            }
            log.warn("Seat Inventory returned client error {} during lookup for booking {}",
                    ex.getStatusCode(), bookingId);
            throw new DownstreamServiceException("Seat Inventory rejected reservation lookup", ex);
        } catch (HttpServerErrorException ex) {
            log.error("Seat Inventory server error {} during lookup for booking {}", ex.getStatusCode(), bookingId);
            throw new DownstreamServiceException("Seat Inventory server error during reservation lookup", ex);
        } catch (ResourceAccessException ex) {
            throw mapResourceAccessException("lookup", bookingId, ex);
        } catch (RestClientException ex) {
            log.error("Seat Inventory lookup response error for booking {}: {}", bookingId, ex.getMessage());
            throw new DownstreamServiceException("Seat Inventory lookup failed due to malformed response", ex);
        }
    }

    /**
     * Preserves compatibility with callers expecting void release semantics.
     */
    public void releaseSeats(UUID bookingId, String reason, String idempotencyKey, String correlationId) {
        releaseSeatsWithOutcome(bookingId, reason, idempotencyKey, correlationId);
    }

    /**
     * Executes an idempotent seat release and distinguishes RELEASED, ALREADY_ABSENT (404),
     * confirmed conflict (409), invalid request (400), and retryable infrastructure errors (5xx/timeout/connection).
     */
    public SeatReleaseOutcome releaseSeatsWithOutcome(
            UUID bookingId,
            String reason,
            String idempotencyKey,
            String correlationId
    ) {
        if (bookingId == null) {
            throw new BadRequestException("INVALID_BOOKING_ID", "Booking ID is required for seat release");
        }
        try {
            ApiResponse<Void> response = inventoryRestClient.post()
                    .uri("/api/inventory/reservations/{bookingId}/release", bookingId)
                    .contentType(MediaType.APPLICATION_JSON)
                    .headers(headers -> applyHeaders(headers, idempotencyKey, correlationId))
                    .body(new SeatReleaseRequest(reason))
                    .retrieve()
                    .body(VOID_RESPONSE_TYPE);

            if (response != null && !response.success()) {
                throw new DownstreamServiceException("Seat Inventory returned unsuccessful release response");
            }
            return SeatReleaseOutcome.RELEASED;
        } catch (HttpClientErrorException ex) {
            if (ex.getStatusCode() == HttpStatus.NOT_FOUND) {
                return SeatReleaseOutcome.ALREADY_ABSENT;
            }
            if (ex.getStatusCode() == HttpStatus.CONFLICT) {
                throw new ConflictException(
                        "SEAT_RESERVATION_CONFIRMED",
                        "Seats are already permanently confirmed and cannot be released"
                );
            }
            if (ex.getStatusCode() == HttpStatus.BAD_REQUEST) {
                throw new BadRequestException("INVALID_SEAT_RELEASE_REQUEST", "Invalid seat release request");
            }
            log.warn("Seat Inventory returned client error {} during release for booking {}",
                    ex.getStatusCode(), bookingId);
            throw new DownstreamServiceException("Seat Inventory rejected seat release request", ex);
        } catch (HttpServerErrorException ex) {
            log.warn("Seat Inventory server error {} during release for booking {}", ex.getStatusCode(), bookingId);
            throw new DownstreamServiceException("Seat Inventory release failed with server error", ex);
        } catch (ResourceAccessException ex) {
            throw mapResourceAccessException("release", bookingId, ex);
        } catch (RestClientException ex) {
            log.warn("Seat Inventory release response error for booking {}: {}", bookingId, ex.getMessage());
            throw new DownstreamServiceException("Seat Inventory release failed due to invalid response", ex);
        }
    }

    private void validateReservationRequest(SeatReservationRequest request) {
        if (request == null || request.bookingId() == null || request.showId() == null
                || request.seatNumbers() == null || request.seatNumbers().isEmpty() || request.ttlSeconds() <= 0) {
            throw new BadRequestException("INVALID_SEAT_REQUEST", "Invalid seat reservation parameters");
        }
    }

    private void validateReservationPayload(
            UUID expectedBookingId,
            SeatReservationResponse data,
            boolean requireReservedState
    ) {
        if (data.bookingId() != null && !expectedBookingId.equals(data.bookingId())) {
            throw new DownstreamServiceException("Seat Inventory returned mismatched bookingId");
        }
        InventoryReservationStatus parsed;
        try {
            parsed = InventoryReservationStatus.fromRemoteStatus(data.status());
        } catch (IllegalArgumentException ex) {
            throw new DownstreamServiceException("Seat Inventory returned invalid reservation status", ex);
        }
        if (requireReservedState && parsed != InventoryReservationStatus.RESERVED) {
            throw new DownstreamServiceException("Seat Inventory returned unexpected reservation status: " + parsed);
        }
        if (parsed == InventoryReservationStatus.RESERVED && data.lockExpiresAt() == null) {
            throw new DownstreamServiceException("Seat Inventory returned RESERVED status without lockExpiresAt");
        }
    }

    private InventoryReservationStatus validateLookupPayload(UUID expectedBookingId, SeatReservationResponse data) {
        validateReservationPayload(expectedBookingId, data, false);
        if (data.bookingId() == null || data.showId() == null) {
            throw new DownstreamServiceException("Seat Inventory lookup response is missing bookingId or showId");
        }
        return InventoryReservationStatus.fromRemoteStatus(data.status());
    }

    private DownstreamServiceException mapResourceAccessException(
            String operation,
            UUID bookingId,
            ResourceAccessException ex
    ) {
        if (isTimeout(ex)) {
            log.warn("Seat Inventory {} timed out for booking {} (remote outcome ambiguous)", operation, bookingId);
            return new DownstreamServiceException(
                    "Seat Inventory " + operation + " timed out; remote outcome is ambiguous",
                    ex
            );
        }
        log.warn("Seat Inventory {} failed due to connection error for booking {}: {}",
                operation, bookingId, ex.getMessage());
        return new DownstreamServiceException("Seat Inventory service is unreachable during " + operation, ex);
    }

    private boolean isTimeout(ResourceAccessException ex) {
        Throwable cursor = ex.getCause();
        while (cursor != null) {
            if (cursor instanceof SocketTimeoutException) {
                return true;
            }
            cursor = cursor.getCause();
        }
        String msg = ex.getMessage();
        return msg != null && msg.toLowerCase().contains("timed out");
    }

    private void applyHeaders(HttpHeaders headers, String idempotencyKey, String correlationId) {
        if (idempotencyKey != null && !idempotencyKey.isBlank()) {
            headers.set(HEADER_IDEMPOTENCY_KEY, idempotencyKey);
        }
        if (correlationId != null && !correlationId.isBlank()) {
            headers.set(SecurityHeaders.HEADER_CORRELATION_ID, correlationId);
        }
    }
}
