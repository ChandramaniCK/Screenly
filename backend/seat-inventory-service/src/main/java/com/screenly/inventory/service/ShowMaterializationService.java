package com.screenly.inventory.service;

import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.payload.ShowCreatedEvent;

public interface ShowMaterializationService {

    /**
     * Validates and materializes authoritative show inventory and seat rows from a ShowCreatedEvent.
     */
    void handleShowCreated(EventEnvelope<ShowCreatedEvent> envelope);
}
