package com.screenly.booking.controller;

import com.screenly.booking.dto.request.CancelBookingRequest;
import com.screenly.booking.dto.request.CreateBookingRequest;
import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.service.BookingService;
import com.screenly.common.dto.ApiResponse;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.exception.UnauthorizedException;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.InternalIdentityAssertionService;
import com.screenly.common.security.SecurityHeaders;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

/**
 * Authenticated endpoints for creating, viewing, and cancelling ticket bookings.
 */
@Validated
@RestController
@RequestMapping("/api/bookings")
@RequiredArgsConstructor
public class BookingController {

    private final BookingService bookingService;

    @PostMapping
    public ResponseEntity<ApiResponse<BookingResponse>> createBooking(
            Authentication authentication,
            @Valid @RequestBody CreateBookingRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_USER_EMAIL, required = false) String userEmail,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyKey,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        UUID userId = parseUserId(authentication);
        String resolvedEmail = resolveUserEmail(authentication, userEmail);
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        BookingService.CreateBookingResult result =
                bookingService.createBooking(request, userId, resolvedEmail, idempotencyKey, correlationId);
        if (result.replayed()) {
            return ResponseEntity.ok(ApiResponse.ok(result.booking(), "Existing booking returned", correlationId));
        }
        return ResponseEntity.status(HttpStatus.CREATED)
                .body(ApiResponse.ok(result.booking(), "Booking created successfully", correlationId));
    }

    @GetMapping
    public ResponseEntity<ApiResponse<PageResponse<BookingResponse>>> listMyBookings(
            Authentication authentication,
            @RequestParam(defaultValue = "0") @Min(value = 0, message = "Page index must not be negative") int page,
            @RequestParam(defaultValue = "20")
            @Min(value = 1, message = "Page size must be at least 1")
            @Max(value = 50, message = "Page size must not exceed 50") int size,
            @RequestParam(required = false) String sortBy,
            @RequestParam(required = false) String sortDir,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        UUID userId = parseUserId(authentication);
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        PageResponse<BookingResponse> resultPage = (sortBy == null && sortDir == null)
                ? bookingService.listUserBookings(userId, page, size)
                : bookingService.listUserBookings(
                        userId,
                        page,
                        size,
                        sortBy != null ? sortBy : "createdAt",
                        sortDir != null ? sortDir : "desc"
                );
        return ResponseEntity.ok(ApiResponse.ok(
                resultPage,
                "Bookings fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/{bookingId}")
    public ResponseEntity<ApiResponse<BookingResponse>> getBookingById(
            Authentication authentication,
            @PathVariable UUID bookingId,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        UUID actorUserId = parseUserId(authentication);
        boolean isAdmin = hasAdminRole(authentication);
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        return ResponseEntity.ok(ApiResponse.ok(
                bookingService.getBookingById(bookingId, actorUserId, isAdmin),
                "Booking fetched successfully",
                correlationId
        ));
    }

    @GetMapping("/reference/{bookingReference}")
    public ResponseEntity<ApiResponse<BookingResponse>> getBookingByReference(
            Authentication authentication,
            @PathVariable
            @NotBlank(message = "Booking reference is required")
            @Size(max = 32, message = "Booking reference must not exceed 32 characters")
            @Pattern(regexp = "^(?=.*[A-Za-z0-9])[A-Za-z0-9-]+$", message = "Booking reference format is invalid")
            String bookingReference,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        UUID actorUserId = parseUserId(authentication);
        boolean isAdmin = hasAdminRole(authentication);
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        return ResponseEntity.ok(ApiResponse.ok(
                bookingService.getBookingByReference(bookingReference, actorUserId, isAdmin),
                "Booking fetched successfully",
                correlationId
        ));
    }

    @PostMapping("/{bookingId}/cancel")
    public ResponseEntity<ApiResponse<BookingResponse>> cancelBooking(
            Authentication authentication,
            @PathVariable UUID bookingId,
            @Valid @RequestBody(required = false) CancelBookingRequest request,
            @RequestHeader(value = SecurityHeaders.HEADER_CORRELATION_ID, required = false) String rawCorrelationId
    ) {
        UUID actorUserId = parseUserId(authentication);
        boolean isAdmin = hasAdminRole(authentication);
        String correlationId = CorrelationIdUtils.resolveOrGenerate(rawCorrelationId);
        BookingResponse response = bookingService.cancelBooking(bookingId, request, actorUserId, isAdmin, correlationId);
        return ResponseEntity.ok(ApiResponse.ok(response, "Booking cancelled successfully", correlationId));
    }

    private UUID parseUserId(Authentication authentication) {
        if (authentication == null || authentication.getName() == null) {
            throw new UnauthorizedException("Authenticated user identifier is missing");
        }
        try {
            return UUID.fromString(authentication.getName());
        } catch (IllegalArgumentException ex) {
            throw new UnauthorizedException("Invalid authenticated user identifier");
        }
    }

    private String resolveUserEmail(Authentication authentication, String headerEmail) {
        if (authentication != null && authentication.getDetails() instanceof String verifiedEmail
                && !verifiedEmail.isBlank()) {
            return verifiedEmail;
        }
        try {
            return InternalIdentityAssertionService.normalizeAndValidateEmail(headerEmail);
        } catch (IllegalArgumentException ex) {
            throw new UnauthorizedException(ex.getMessage());
        }
    }

    private boolean hasAdminRole(Authentication authentication) {
        return authentication.getAuthorities().stream()
                .anyMatch(a -> "ROLE_ADMIN".equals(a.getAuthority()));
    }
}
