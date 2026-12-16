package com.screenly.inventory.service.impl;

import com.screenly.common.event.EventEnvelope;
import com.screenly.common.event.payload.ShowCreatedEvent;
import com.screenly.inventory.client.CatalogClient;
import com.screenly.inventory.client.CatalogSeatTemplateResponse;
import com.screenly.inventory.client.CatalogShowResponse;
import com.screenly.inventory.entity.SeatStatus;
import com.screenly.inventory.entity.ShowInventory;
import com.screenly.inventory.entity.ShowInventoryStatus;
import com.screenly.inventory.entity.ShowSeat;
import com.screenly.inventory.exception.InvalidCatalogDataException;
import com.screenly.inventory.repository.ProcessedEventRepository;
import com.screenly.inventory.repository.ShowInventoryRepository;
import com.screenly.inventory.repository.ShowSeatRepository;
import com.screenly.inventory.service.ShowMaterializationService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class ShowMaterializationServiceImpl implements ShowMaterializationService {

    private static final String SHOW_STATUS_SCHEDULED = "SCHEDULED";
    private static final String SHOW_STATUS_CANCELLED = "CANCELLED";
    private static final int MAX_SEAT_NUMBER_LENGTH = 16;
    private static final int MAX_ROW_LABEL_LENGTH = 8;
    private static final int MAX_SEAT_TIER_LENGTH = 30;
    private static final BigDecimal MAX_PRICE_MULTIPLIER = new BigDecimal("10.00");
    private static final BigDecimal MAX_SEAT_PRICE = new BigDecimal("99999999.99");

    private final CatalogClient catalogClient;
    private final ProcessedEventRepository processedEventRepository;
    private final ShowInventoryRepository showInventoryRepository;
    private final ShowSeatRepository showSeatRepository;
    private final TransactionTemplate transactionTemplate;

    @Override
    public void handleShowCreated(EventEnvelope<ShowCreatedEvent> envelope) {
        if (envelope == null || envelope.eventId() == null || envelope.payload() == null) {
            throw new IllegalArgumentException("ShowCreatedEvent envelope is missing required eventId or payload");
        }

        ShowCreatedEvent event = envelope.payload();
        validateEventFields(event);

        if (processedEventRepository.existsById(envelope.eventId())) {
            log.debug("Skipping already processed ShowCreatedEvent {} for show {}", envelope.eventId(), event.showId());
            return;
        }

        String eventType = (envelope.eventType() != null && !envelope.eventType().isBlank())
                ? envelope.eventType()
                : "ShowCreatedEvent";

        // Fetch authoritative show & seat template data from Event Catalog outside any database transaction
        CatalogShowResponse show = catalogClient.getShow(event.showId(), envelope.correlationId());
        validateCatalogShowMatchesEvent(show, event);

        String normalizedStatus = show.status().trim().toUpperCase(Locale.ROOT);
        if (!SHOW_STATUS_CANCELLED.equals(normalizedStatus) && !SHOW_STATUS_SCHEDULED.equals(normalizedStatus)) {
            throw new InvalidCatalogDataException(
                    "Unexpected Catalog show status '" + show.status() + "' for show " + show.id()
            );
        }

        if (show.priceMultiplier() == null
                || show.priceMultiplier().compareTo(BigDecimal.ZERO) <= 0
                || show.priceMultiplier().compareTo(MAX_PRICE_MULTIPLIER) > 0) {
            throw new InvalidCatalogDataException(
                    "Catalog show priceMultiplier must be between 0 and " + MAX_PRICE_MULTIPLIER + " for show " + show.id()
            );
        }

        if (SHOW_STATUS_CANCELLED.equals(normalizedStatus)) {
            handleCancelledShow(envelope.eventId(), eventType, envelope.correlationId(), show);
            return;
        }

        List<CatalogSeatTemplateResponse> templates = catalogClient.getScreenSeats(show.screenId(), envelope.correlationId());
        List<PreparedSeat> preparedSeats = validateAndPrepareSeats(show, templates);

        Instant showStartTime = show.startTime().truncatedTo(ChronoUnit.MILLIS);

        transactionTemplate.executeWithoutResult(status -> {
            Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            int insertedEvent = processedEventRepository.insertIfAbsent(
                    envelope.eventId(),
                    eventType,
                    null,
                    show.id(),
                    now
            );
            if (insertedEvent == 0) {
                log.debug("Concurrent ShowCreatedEvent {} already processed for show {}", envelope.eventId(), show.id());
                return;
            }

            int insertedShow = showInventoryRepository.insertIfAbsent(
                    show.id(),
                    show.eventId(),
                    show.screenId(),
                    showStartTime,
                    preparedSeats.size(),
                    ShowInventoryStatus.ACTIVE.name(),
                    now,
                    now
            );
            if (insertedShow == 0) {
                log.info("Show {} already materialized; marked event {} processed", show.id(), envelope.eventId());
                return;
            }

            persistShowSeats(show.id(), preparedSeats);
            log.info("Materialized inventory for show {} with {} seats (event {})",
                    show.id(), preparedSeats.size(), envelope.eventId());
        });
    }

    private void handleCancelledShow(
            java.util.UUID eventId,
            String eventType,
            String correlationId,
            CatalogShowResponse show
    ) {
        List<PreparedSeat> preparedSeats = List.of();
        if (!showInventoryRepository.existsById(show.id())) {
            List<CatalogSeatTemplateResponse> templates = catalogClient.getScreenSeats(show.screenId(), correlationId);
            preparedSeats = validateAndPrepareSeats(show, templates);
        }

        Instant showStartTime = show.startTime().truncatedTo(ChronoUnit.MILLIS);
        List<PreparedSeat> seatsToPersist = preparedSeats;

        transactionTemplate.executeWithoutResult(status -> {
            Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            int insertedEvent = processedEventRepository.insertIfAbsent(
                    eventId,
                    eventType,
                    null,
                    show.id(),
                    now
            );
            if (insertedEvent == 0) {
                return;
            }
            if (seatsToPersist.isEmpty()) {
                showInventoryRepository.findById(show.id()).ifPresent(existing -> {
                    if (existing.getStatus() != ShowInventoryStatus.CANCELLED) {
                        existing.setStatus(ShowInventoryStatus.CANCELLED);
                        showInventoryRepository.save(existing);
                    }
                });
            } else {
                showInventoryRepository.upsertCancelled(
                        show.id(),
                        show.eventId(),
                        show.screenId(),
                        showStartTime,
                        seatsToPersist.size(),
                        now,
                        now
                );
                if (!showSeatRepository.existsByShowShowId(show.id())) {
                    persistShowSeats(show.id(), seatsToPersist);
                }
            }
            log.info("Recorded cancelled inventory state for show {} (event {})", show.id(), eventId);
        });
    }

    private void persistShowSeats(java.util.UUID showId, List<PreparedSeat> preparedSeats) {
        ShowInventory managedShow = showInventoryRepository.findById(showId)
                .orElseThrow(() -> new IllegalStateException("ShowInventory not found after insert: " + showId));

        List<ShowSeat> showSeats = new ArrayList<>(preparedSeats.size());
        for (PreparedSeat seat : preparedSeats) {
            showSeats.add(ShowSeat.builder()
                    .show(managedShow)
                    .seatNumber(seat.seatNumber())
                    .rowLabel(seat.rowLabel())
                    .columnNumber(seat.columnNumber())
                    .seatTier(seat.seatTier())
                    .price(seat.price())
                    .status(SeatStatus.AVAILABLE)
                    .build());
        }
        showSeatRepository.saveAllAndFlush(showSeats);
    }

    private void validateEventFields(ShowCreatedEvent event) {
        if (event.showId() == null || event.eventId() == null || event.screenId() == null || event.startTime() == null) {
            throw new IllegalArgumentException(
                    "ShowCreatedEvent must include non-null showId, eventId, screenId, and startTime"
            );
        }
    }

    private void validateCatalogShowMatchesEvent(CatalogShowResponse show, ShowCreatedEvent event) {
        if (show.id() == null || !show.id().equals(event.showId())) {
            throw new InvalidCatalogDataException("Catalog show id mismatch for show " + event.showId());
        }
        if (show.eventId() == null || !show.eventId().equals(event.eventId())) {
            throw new InvalidCatalogDataException("Catalog eventId mismatch for show " + event.showId());
        }
        if (show.screenId() == null || !show.screenId().equals(event.screenId())) {
            throw new InvalidCatalogDataException("Catalog screenId mismatch for show " + event.showId());
        }
        if (show.startTime() == null) {
            throw new InvalidCatalogDataException("Catalog show startTime is missing for show " + event.showId());
        }
        if (show.status() == null || show.status().isBlank()) {
            throw new InvalidCatalogDataException("Catalog show status is missing for show " + event.showId());
        }
    }

    private List<PreparedSeat> validateAndPrepareSeats(
            CatalogShowResponse show,
            List<CatalogSeatTemplateResponse> templates
    ) {
        if (templates == null || templates.isEmpty()) {
            throw new InvalidCatalogDataException(
                    "Event Catalog returned no seat templates for screen " + show.screenId()
            );
        }

        Set<String> seenSeatNumbers = new HashSet<>(templates.size());
        List<PreparedSeat> prepared = new ArrayList<>(templates.size());

        for (CatalogSeatTemplateResponse template : templates) {
            if (template == null) {
                throw new InvalidCatalogDataException("Null seat template returned for screen " + show.screenId());
            }
            if (template.screenId() == null || !template.screenId().equals(show.screenId())) {
                throw new InvalidCatalogDataException(
                        "Seat template screenId mismatch for show " + show.id() + ", expected " + show.screenId()
                );
            }

            String seatNumber = normalizeRequiredText(template.seatNumber(), "seatNumber", MAX_SEAT_NUMBER_LENGTH);
            if (!seenSeatNumbers.add(seatNumber)) {
                throw new InvalidCatalogDataException(
                        "Duplicate seatNumber '" + seatNumber + "' returned for screen " + show.screenId()
                );
            }

            String rowLabel = normalizeRequiredText(template.rowLabel(), "rowLabel", MAX_ROW_LABEL_LENGTH);
            if (template.columnNumber() <= 0) {
                throw new InvalidCatalogDataException(
                        "Seat columnNumber must be positive for seat " + seatNumber
                );
            }
            String seatTier = normalizeRequiredText(template.seatTier(), "seatTier", MAX_SEAT_TIER_LENGTH);

            if (template.defaultPrice() == null || template.defaultPrice().compareTo(BigDecimal.ZERO) <= 0) {
                throw new InvalidCatalogDataException(
                        "Seat defaultPrice must be positive for seat " + seatNumber
                );
            }

            BigDecimal computedPrice = template.defaultPrice()
                    .multiply(show.priceMultiplier())
                    .setScale(2, RoundingMode.HALF_UP);
            if (computedPrice.compareTo(BigDecimal.ZERO) <= 0 || computedPrice.compareTo(MAX_SEAT_PRICE) > 0) {
                throw new InvalidCatalogDataException(
                        "Computed seat price out of allowed range for seat " + seatNumber
                );
            }

            prepared.add(new PreparedSeat(seatNumber, rowLabel, template.columnNumber(), seatTier, computedPrice));
        }

        return prepared;
    }

    private String normalizeRequiredText(String raw, String fieldName, int maxLength) {
        if (raw == null || raw.isBlank()) {
            throw new InvalidCatalogDataException("Missing required seat template field: " + fieldName);
        }
        String normalized = raw.trim().toUpperCase(Locale.ROOT);
        if (normalized.length() > maxLength) {
            throw new InvalidCatalogDataException(
                    "Seat template field " + fieldName + " exceeds max length " + maxLength
            );
        }
        return normalized;
    }

    private record PreparedSeat(
            String seatNumber,
            String rowLabel,
            int columnNumber,
            String seatTier,
            BigDecimal price
    ) {
    }
}
