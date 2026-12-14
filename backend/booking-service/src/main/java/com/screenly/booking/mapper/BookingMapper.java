package com.screenly.booking.mapper;

import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.dto.response.BookingSeatResponse;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingSeat;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class BookingMapper {

    public BookingResponse toBookingResponse(Booking booking) {
        List<BookingSeatResponse> seatResponses = booking.getSeats()
                .stream()
                .map(this::toBookingSeatResponse)
                .toList();
        return toBookingResponse(booking, seatResponses);
    }

    public BookingResponse toBookingResponse(Booking booking, List<BookingSeatResponse> seatResponses) {
        return new BookingResponse(
                booking.getId(),
                booking.getBookingReference(),
                booking.getUserId(),
                booking.getUserEmail(),
                booking.getShowId(),
                booking.getEventId(),
                booking.getEventTitle(),
                booking.getVenueName(),
                booking.getScreenName(),
                booking.getShowStartTime(),
                booking.getTotalAmount(),
                booking.getCurrency(),
                booking.getStatus(),
                booking.getFailureReason(),
                booking.getTransactionReference(),
                booking.getExpiresAt(),
                booking.getConfirmedAt(),
                booking.getCancelledAt(),
                booking.getCreatedAt(),
                booking.getUpdatedAt(),
                seatResponses != null ? seatResponses : List.of()
        );
    }

    public BookingSeatResponse toBookingSeatResponse(BookingSeat seat) {
        return new BookingSeatResponse(
                seat.getId(),
                seat.getSeatNumber(),
                seat.getSeatTier(),
                seat.getPrice()
        );
    }
}
