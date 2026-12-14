package com.screenly.booking.service;

import com.screenly.booking.dto.request.CancelBookingRequest;
import com.screenly.booking.dto.request.CreateBookingRequest;
import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.common.dto.PageResponse;

import java.util.UUID;

public interface BookingService {

    record CreateBookingResult(BookingResponse booking, boolean replayed) {
    }

    CreateBookingResult createBooking(
            CreateBookingRequest request,
            UUID userId,
            String userEmail,
            String idempotencyKey,
            String correlationId
    );

    default BookingResponse createBooking(
            CreateBookingRequest request,
            UUID userId,
            String userEmail,
            String correlationId
    ) {
        return createBooking(request, userId, userEmail, null, correlationId).booking();
    }

    PageResponse<BookingResponse> listUserBookings(UUID userId, int page, int size);

    default PageResponse<BookingResponse> listUserBookings(
            UUID userId,
            int page,
            int size,
            String sortBy,
            String sortDir
    ) {
        return listUserBookings(userId, page, size);
    }

    BookingResponse getBookingById(UUID bookingId, UUID actorUserId, boolean isAdmin);

    BookingResponse getBookingByReference(String bookingReference, UUID actorUserId, boolean isAdmin);

    BookingResponse cancelBooking(
            UUID bookingId,
            CancelBookingRequest request,
            UUID actorUserId,
            boolean isAdmin,
            String correlationId
    );
}
