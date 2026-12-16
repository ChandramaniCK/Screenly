package com.screenly.inventory.repository;

import com.screenly.inventory.entity.SeatReservationItem;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;
import java.util.UUID;

public interface SeatReservationItemRepository extends JpaRepository<SeatReservationItem, UUID> {

    List<SeatReservationItem> findAllByReservationIdOrderBySeatNumberAsc(UUID reservationId);
}
