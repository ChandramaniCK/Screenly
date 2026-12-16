package com.screenly.inventory.service;

import com.screenly.inventory.dto.response.ShowSeatAvailabilityResponse;

import java.util.UUID;

public interface InventoryQueryService {

    ShowSeatAvailabilityResponse getShowSeatAvailability(UUID showId);
}
