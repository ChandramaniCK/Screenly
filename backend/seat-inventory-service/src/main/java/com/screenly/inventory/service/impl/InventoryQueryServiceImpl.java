package com.screenly.inventory.service.impl;

import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.inventory.dto.response.ShowSeatAvailabilityResponse;
import com.screenly.inventory.entity.ShowInventory;
import com.screenly.inventory.entity.ShowSeat;
import com.screenly.inventory.mapper.InventoryMapper;
import com.screenly.inventory.repository.ShowInventoryRepository;
import com.screenly.inventory.repository.ShowSeatRepository;
import com.screenly.inventory.service.InventoryQueryService;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
public class InventoryQueryServiceImpl implements InventoryQueryService {

    private final ShowInventoryRepository showInventoryRepository;
    private final ShowSeatRepository showSeatRepository;
    private final InventoryMapper inventoryMapper;

    @Override
    @Transactional(readOnly = true)
    public ShowSeatAvailabilityResponse getShowSeatAvailability(UUID showId) {
        ShowInventory show = showInventoryRepository.findById(showId)
                .orElseThrow(() -> new ResourceNotFoundException("Show inventory not found: " + showId));

        List<ShowSeat> seats = showSeatRepository
                .findAllByShowShowIdOrderByRowLabelAscColumnNumberAscSeatNumberAsc(showId);

        return inventoryMapper.toShowSeatAvailabilityResponse(show, seats);
    }
}
