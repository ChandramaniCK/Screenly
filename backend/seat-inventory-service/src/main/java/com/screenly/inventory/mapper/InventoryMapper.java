package com.screenly.inventory.mapper;

import com.screenly.inventory.dto.response.SeatAvailabilityResponse;
import com.screenly.inventory.dto.response.ShowSeatAvailabilityResponse;
import com.screenly.inventory.entity.SeatStatus;
import com.screenly.inventory.entity.ShowInventory;
import com.screenly.inventory.entity.ShowInventoryStatus;
import com.screenly.inventory.entity.ShowSeat;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class InventoryMapper {

    private static final String STATUS_UNAVAILABLE = "UNAVAILABLE";

    public ShowSeatAvailabilityResponse toShowSeatAvailabilityResponse(ShowInventory show, List<ShowSeat> seats) {
        boolean showCancelled = show.getStatus() == ShowInventoryStatus.CANCELLED;
        long availableSeats = 0L;
        long lockedSeats = 0L;
        long bookedSeats = 0L;

        for (ShowSeat seat : seats) {
            if (seat.getStatus() == SeatStatus.AVAILABLE) {
                if (!showCancelled) {
                    availableSeats++;
                }
            } else if (seat.getStatus() == SeatStatus.LOCKED) {
                lockedSeats++;
            } else if (seat.getStatus() == SeatStatus.BOOKED) {
                bookedSeats++;
            }
        }

        List<SeatAvailabilityResponse> seatResponses = seats.stream()
                .map(seat -> toSeatAvailabilityResponse(seat, showCancelled))
                .toList();

        return new ShowSeatAvailabilityResponse(
                show.getShowId(),
                show.getEventId(),
                show.getScreenId(),
                show.getShowStartTime(),
                show.getStatus().name(),
                show.getTotalSeats(),
                availableSeats,
                lockedSeats,
                bookedSeats,
                seatResponses
        );
    }

    public SeatAvailabilityResponse toSeatAvailabilityResponse(ShowSeat seat) {
        return toSeatAvailabilityResponse(seat, false);
    }

    private SeatAvailabilityResponse toSeatAvailabilityResponse(ShowSeat seat, boolean showCancelled) {
        String effectiveStatus = (showCancelled && seat.getStatus() == SeatStatus.AVAILABLE)
                ? STATUS_UNAVAILABLE
                : seat.getStatus().name();
        return new SeatAvailabilityResponse(
                seat.getId(),
                seat.getSeatNumber(),
                seat.getRowLabel(),
                seat.getColumnNumber(),
                seat.getSeatTier(),
                seat.getPrice(),
                effectiveStatus
        );
    }
}
