package com.screenly.booking.service.impl;

import com.screenly.booking.client.CatalogClient;
import com.screenly.booking.client.CatalogSeatTemplateDto;
import com.screenly.booking.client.CatalogShowDto;
import com.screenly.booking.client.SeatInventoryClient;
import com.screenly.booking.client.SeatReservationRequest;
import com.screenly.booking.client.SeatReservationResponse;
import com.screenly.booking.dto.request.CancelBookingRequest;
import com.screenly.booking.dto.request.CreateBookingRequest;
import com.screenly.booking.dto.response.BookingResponse;
import com.screenly.booking.dto.response.BookingSeatResponse;
import com.screenly.booking.entity.Booking;
import com.screenly.booking.entity.BookingSeat;
import com.screenly.booking.entity.BookingStatus;
import com.screenly.booking.exception.DownstreamServiceException;
import com.screenly.booking.mapper.BookingMapper;
import com.screenly.booking.repository.BookingRepository;
import com.screenly.booking.repository.BookingSeatProjection;
import com.screenly.booking.repository.BookingSeatRepository;
import com.screenly.booking.service.BookingService;
import com.screenly.common.dto.PageResponse;
import com.screenly.common.exception.BadRequestException;
import com.screenly.common.exception.ConflictException;
import com.screenly.common.exception.ForbiddenException;
import com.screenly.common.exception.ResourceNotFoundException;
import com.screenly.common.exception.UnauthorizedException;
import com.screenly.common.security.CorrelationIdUtils;
import com.screenly.common.security.InternalIdentityAssertionService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.OptimisticLockingFailureException;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class BookingServiceImpl implements BookingService {

    private static final String MODE_ASYNC_EVENT = "ASYNC_EVENT";
    private static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;
    private static final int MAX_PAGE_SIZE = 50;
    private static final int MAX_BOOKING_REFERENCE_LENGTH = 32;
    private static final Pattern BOOKING_REFERENCE_PATTERN = Pattern.compile("^(?=.*[A-Za-z0-9])[A-Za-z0-9-]+$");
    private static final Map<String, String> ALLOWED_SORT_FIELDS = Map.of(
            "createdAt", "createdAt",
            "showStartTime", "showStartTime",
            "totalAmount", "totalAmount",
            "status", "status"
    );
    private static final int MAX_EVENT_TITLE_LENGTH = 200;
    private static final int MAX_VENUE_NAME_LENGTH = 150;
    private static final int MAX_SCREEN_NAME_LENGTH = 80;
    private static final int MAX_SEAT_TIER_LENGTH = 30;
    private static final BigDecimal MAX_PRICE_MULTIPLIER = new BigDecimal("10.00");
    private static final BigDecimal MAX_MONETARY_AMOUNT = new BigDecimal("99999999.99");
    private static final DateTimeFormatter REF_DATE_FORMAT =
            DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC);

    private final BookingRepository bookingRepository;
    private final BookingSeatRepository bookingSeatRepository;
    private final BookingTransactionService transactionService;
    private final BookingMapper bookingMapper;
    private final CatalogClient catalogClient;
    private final SeatInventoryClient seatInventoryClient;
    private final SeatReleaseExecutor seatReleaseExecutor;

    @Value("${screenly.booking.reservation-ttl-seconds:300}")
    private int reservationTtlSeconds;

    @Value("${screenly.inventory.reservation-mode:SYNC_HTTP}")
    private String reservationMode;

    @Override
    public CreateBookingResult createBooking(
            CreateBookingRequest request,
            UUID userId,
            String userEmail,
            String rawIdempotencyKey,
            String correlationId
    ) {
        if (userId == null) {
            throw new UnauthorizedException("Authenticated user identity headers are missing");
        }
        String normalizedEmail;
        try {
            normalizedEmail = InternalIdentityAssertionService.normalizeAndValidateEmail(userEmail);
        } catch (IllegalArgumentException ex) {
            throw new UnauthorizedException(ex.getMessage());
        }

        List<String> normalizedSeats = normalizeAndValidateSeats(request.seatNumbers());
        String idempotencyKey = normalizeIdempotencyKey(rawIdempotencyKey);
        String requestHash = idempotencyKey != null ? computeRequestHash(request.showId(), normalizedSeats) : null;

        if (idempotencyKey != null) {
            Optional<Booking> existing = bookingRepository.findWithSeatsByUserIdAndIdempotencyKey(userId, idempotencyKey);
            if (existing.isPresent()) {
                return verifyAndReplay(existing.get(), requestHash);
            }
        }

        CatalogShowDto show = catalogClient.getShow(request.showId(), correlationId);
        validateCatalogShow(request.showId(), show);
        validateShowBookable(show);

        List<CatalogSeatTemplateDto> templates = catalogClient.getScreenSeats(show.screenId(), correlationId);
        if (templates == null) {
            throw new DownstreamServiceException("Event Catalog returned a null seat layout");
        }
        Map<String, CatalogSeatTemplateDto> seatMap = new java.util.LinkedHashMap<>();
        for (CatalogSeatTemplateDto template : templates) {
            if (template == null || template.seatNumber() == null || template.seatNumber().isBlank()) {
                throw new DownstreamServiceException("Event Catalog returned an invalid seat template entry");
            }
            seatMap.putIfAbsent(template.seatNumber().trim().toUpperCase(Locale.ROOT), template);
        }

        BigDecimal multiplier = show.priceMultiplier();
        List<BookingSeat> bookingSeats = new ArrayList<>(normalizedSeats.size());
        BigDecimal totalAmount = BigDecimal.ZERO;

        for (String seatNumber : normalizedSeats) {
            CatalogSeatTemplateDto template = seatMap.get(seatNumber);
            if (template == null) {
                throw new BadRequestException("INVALID_SEAT", "Seat does not exist on screen: " + seatNumber);
            }
            validateCatalogSeatTemplate(show.screenId(), template);
            BigDecimal seatPrice = template.defaultPrice()
                    .multiply(multiplier)
                    .setScale(2, RoundingMode.HALF_UP);
            if (seatPrice.compareTo(BigDecimal.ZERO) < 0 || seatPrice.compareTo(MAX_MONETARY_AMOUNT) > 0) {
                throw new DownstreamServiceException("Event Catalog returned out-of-range seat price calculation");
            }
            bookingSeats.add(BookingSeat.builder()
                    .seatNumber(seatNumber)
                    .seatTier(template.seatTier().trim())
                    .price(seatPrice)
                    .build());
            totalAmount = totalAmount.add(seatPrice);
        }

        BigDecimal scaledTotal = totalAmount.setScale(2, RoundingMode.HALF_UP);
        if (scaledTotal.compareTo(BigDecimal.ZERO) < 0 || scaledTotal.compareTo(MAX_MONETARY_AMOUNT) > 0) {
            throw new DownstreamServiceException("Event Catalog returned out-of-range total booking amount");
        }

        String bookingReference = generateUniqueReference();
        Instant expiresAt = Instant.now().plusSeconds(reservationTtlSeconds);
        String effectiveCorrelationId = CorrelationIdUtils.resolveOrGenerate(correlationId);
        boolean asyncMode = MODE_ASYNC_EVENT.equalsIgnoreCase(reservationMode);

        BookingResponse pending;
        try {
            pending = transactionService.createPendingBooking(
                    bookingReference,
                    userId,
                    normalizedEmail,
                    idempotencyKey,
                    requestHash,
                    show,
                    bookingSeats,
                    scaledTotal,
                    expiresAt,
                    asyncMode,
                    effectiveCorrelationId
            );
        } catch (DataIntegrityViolationException ex) {
            if (idempotencyKey != null) {
                Optional<Booking> concurrentExisting =
                        bookingRepository.findWithSeatsByUserIdAndIdempotencyKey(userId, idempotencyKey);
                if (concurrentExisting.isPresent()) {
                    return verifyAndReplay(concurrentExisting.get(), requestHash);
                }
            }
            throw ex;
        }

        if (asyncMode) {
            return new CreateBookingResult(pending, false);
        }

        BookingResponse awaiting = coordinateSyncReservation(
                pending.id(),
                show.id(),
                normalizedSeats,
                effectiveCorrelationId
        );
        return new CreateBookingResult(awaiting, false);
    }

    @Override
    @Transactional(readOnly = true)
    public PageResponse<BookingResponse> listUserBookings(UUID userId, int page, int size) {
        return listUserBookings(userId, page, size, "createdAt", "desc");
    }

    @Override
    @Transactional(readOnly = true)
    public PageResponse<BookingResponse> listUserBookings(
            UUID userId,
            int page,
            int size,
            String sortBy,
            String sortDir
    ) {
        if (page < 0) {
            throw new BadRequestException("INVALID_PAGINATION", "Page index must not be negative");
        }
        if (size < 1 || size > MAX_PAGE_SIZE) {
            throw new BadRequestException(
                    "INVALID_PAGINATION",
                    "Page size must be between 1 and " + MAX_PAGE_SIZE
            );
        }

        Sort sort = resolveBookingSort(sortBy, sortDir);
        Page<Booking> bookingPage = bookingRepository.findAllByUserId(userId, PageRequest.of(page, size, sort));
        List<Booking> bookings = bookingPage.getContent();
        if (bookings.isEmpty()) {
            return new PageResponse<>(
                    List.of(),
                    bookingPage.getNumber(),
                    bookingPage.getSize(),
                    bookingPage.getTotalElements(),
                    bookingPage.getTotalPages(),
                    bookingPage.isLast()
            );
        }

        List<UUID> bookingIds = bookings.stream().map(Booking::getId).toList();
        Map<UUID, List<BookingSeatResponse>> seatsByBookingId = new java.util.HashMap<>();
        for (BookingSeatProjection projection : bookingSeatRepository.findSeatProjectionsByBookingIds(bookingIds)) {
            seatsByBookingId
                    .computeIfAbsent(projection.bookingId(), ignored -> new ArrayList<>())
                    .add(new BookingSeatResponse(
                            projection.seatId(),
                            projection.seatNumber(),
                            projection.seatTier(),
                            projection.price()
                    ));
        }

        List<BookingResponse> content = bookings.stream()
                .map(booking -> bookingMapper.toBookingResponse(
                        booking,
                        seatsByBookingId.getOrDefault(booking.getId(), List.of())
                ))
                .toList();

        return new PageResponse<>(
                content,
                bookingPage.getNumber(),
                bookingPage.getSize(),
                bookingPage.getTotalElements(),
                bookingPage.getTotalPages(),
                bookingPage.isLast()
        );
    }

    @Override
    @Transactional(readOnly = true)
    public BookingResponse getBookingById(UUID bookingId, UUID actorUserId, boolean isAdmin) {
        Booking booking = bookingRepository.findWithSeatsById(bookingId)
                .orElseThrow(() -> new ResourceNotFoundException("Booking not found: " + bookingId));
        enforceOwnership(booking, actorUserId, isAdmin);
        return bookingMapper.toBookingResponse(booking);
    }

    @Override
    @Transactional(readOnly = true)
    public BookingResponse getBookingByReference(String bookingReference, UUID actorUserId, boolean isAdmin) {
        String normalizedReference = normalizeAndValidateBookingReference(bookingReference);
        Booking booking = bookingRepository.findWithSeatsByBookingReference(normalizedReference)
                .orElseThrow(() -> new ResourceNotFoundException("Booking not found with reference: " + normalizedReference));
        enforceOwnership(booking, actorUserId, isAdmin);
        return bookingMapper.toBookingResponse(booking);
    }

    private Sort resolveBookingSort(String rawSortBy, String rawSortDir) {
        String field = "createdAt";
        if (rawSortBy != null) {
            String trimmed = rawSortBy.trim();
            String mapped = ALLOWED_SORT_FIELDS.get(trimmed);
            if (mapped == null) {
                throw new BadRequestException(
                        "INVALID_SORT",
                        "Unsupported sort field; allowed values: createdAt, showStartTime, totalAmount, status"
                );
            }
            field = mapped;
        }

        Sort.Direction direction = Sort.Direction.DESC;
        if (rawSortDir != null) {
            String trimmedDir = rawSortDir.trim().toLowerCase(Locale.ROOT);
            if ("asc".equals(trimmedDir)) {
                direction = Sort.Direction.ASC;
            } else if ("desc".equals(trimmedDir)) {
                direction = Sort.Direction.DESC;
            } else {
                throw new BadRequestException("INVALID_SORT", "Sort direction must be 'asc' or 'desc'");
            }
        }

        return Sort.by(new Sort.Order(direction, field), new Sort.Order(direction, "id"));
    }

    private String normalizeAndValidateBookingReference(String bookingReference) {
        if (bookingReference == null || bookingReference.isBlank()) {
            throw new BadRequestException("INVALID_BOOKING_REFERENCE", "Booking reference is required");
        }
        String trimmed = bookingReference.trim();
        if (trimmed.length() > MAX_BOOKING_REFERENCE_LENGTH || !BOOKING_REFERENCE_PATTERN.matcher(trimmed).matches()) {
            throw new BadRequestException("INVALID_BOOKING_REFERENCE", "Booking reference format is invalid");
        }
        return trimmed.toUpperCase(Locale.ROOT);
    }

    @Override
    public BookingResponse cancelBooking(
            UUID bookingId,
            CancelBookingRequest request,
            UUID actorUserId,
            boolean isAdmin,
            String correlationId
    ) {
        String reason = request != null ? request.reason() : null;
        BookingTransactionService.CancelResult result;
        try {
            result = transactionService.cancelBooking(bookingId, actorUserId, isAdmin, reason, correlationId);
        } catch (OptimisticLockingFailureException ex) {
            // Retry once if a concurrent transition (e.g. PENDING_SEAT_LOCK -> AWAITING_PAYMENT) bumped @Version
            result = transactionService.cancelBooking(bookingId, actorUserId, isAdmin, reason, correlationId);
        }

        if (result.transitioned()) {
            seatReleaseExecutor.executeImmediateRelease(bookingId, correlationId);
        }
        return result.response().dto();
    }

    private BookingResponse coordinateSyncReservation(
            UUID bookingId,
            UUID showId,
            List<String> seatNumbers,
            String correlationId
    ) {
        try {
            SeatReservationResponse reservation = seatInventoryClient.reserveSeats(
                    new SeatReservationRequest(bookingId, showId, seatNumbers, reservationTtlSeconds),
                    bookingId.toString(),
                    correlationId
            );
            BookingTransactionService.AwaitingPaymentResult outcome = transactionService.markAwaitingPayment(
                    bookingId,
                    reservation.lockExpiresAt(),
                    correlationId
            );
            if (!outcome.transitioned() && outcome.currentStatus() != BookingStatus.AWAITING_PAYMENT) {
                transactionService.scheduleCompensatingRelease(
                        bookingId,
                        "Compensating release after concurrent cancellation or expiration"
                );
                seatReleaseExecutor.executeImmediateRelease(bookingId, correlationId);
                throw new ConflictException(
                        "BOOKING_STATE_CONFLICT",
                        "Booking was " + outcome.currentStatus().name().toLowerCase(Locale.ROOT)
                                + " while seat reservation was in progress"
                );
            }
            return outcome.response();
        } catch (ConflictException ex) {
            if (!"BOOKING_STATE_CONFLICT".equals(ex.getErrorCode())) {
                transactionService.markReservationFailed(bookingId, ex.getMessage(), false, correlationId);
            }
            throw ex;
        } catch (BadRequestException | ResourceNotFoundException ex) {
            transactionService.markReservationFailed(bookingId, ex.getMessage(), false, correlationId);
            throw ex;
        } catch (DownstreamServiceException ex) {
            transactionService.markReservationFailed(
                    bookingId,
                    "Seat reservation timed out or service unavailable",
                    true,
                    correlationId
            );
            seatReleaseExecutor.executeImmediateRelease(bookingId, correlationId);
            throw ex;
        }
    }

    private CreateBookingResult verifyAndReplay(Booking existing, String requestHash) {
        if (existing.getRequestHash() == null || !existing.getRequestHash().equals(requestHash)) {
            throw new ConflictException(
                    "IDEMPOTENCY_KEY_REUSED",
                    "Idempotency-Key has already been used for a different booking request"
            );
        }
        return new CreateBookingResult(bookingMapper.toBookingResponse(existing), true);
    }

    private String normalizeIdempotencyKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            return null;
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
            throw new BadRequestException(
                    "INVALID_IDEMPOTENCY_KEY",
                    "Idempotency-Key header must not exceed 128 characters"
            );
        }
        return trimmed;
    }

    private String computeRequestHash(UUID showId, List<String> normalizedSeats) {
        String canonical = showId + "|" + normalizedSeats.stream().sorted().collect(Collectors.joining(","));
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }

    private List<String> normalizeAndValidateSeats(List<String> rawSeats) {
        Set<String> unique = new LinkedHashSet<>();
        for (String seat : rawSeats) {
            String normalized = seat.trim().toUpperCase(Locale.ROOT);
            if (!unique.add(normalized)) {
                throw new BadRequestException("DUPLICATE_SEAT", "Duplicate seat selected: " + normalized);
            }
        }
        return List.copyOf(unique);
    }

    private void validateCatalogShow(UUID requestedShowId, CatalogShowDto show) {
        if (show == null || show.id() == null || !show.id().equals(requestedShowId)) {
            throw new DownstreamServiceException("Event Catalog returned mismatched or missing show metadata");
        }
        if (show.eventId() == null || show.screenId() == null) {
            throw new DownstreamServiceException("Event Catalog show response is missing eventId or screenId");
        }
        if (isBlankOrExceeds(show.eventTitle(), MAX_EVENT_TITLE_LENGTH)
                || isBlankOrExceeds(show.venueName(), MAX_VENUE_NAME_LENGTH)
                || isBlankOrExceeds(show.screenName(), MAX_SCREEN_NAME_LENGTH)
                || show.status() == null || show.status().isBlank()) {
            throw new DownstreamServiceException("Event Catalog show response is missing or invalid metadata");
        }
        if (show.showDate() == null || show.startTime() == null || show.endTime() == null
                || !show.endTime().isAfter(show.startTime())) {
            throw new DownstreamServiceException("Event Catalog show response contains invalid schedule timestamps");
        }
        if (show.priceMultiplier() == null
                || show.priceMultiplier().compareTo(BigDecimal.ZERO) <= 0
                || show.priceMultiplier().compareTo(MAX_PRICE_MULTIPLIER) > 0) {
            throw new DownstreamServiceException("Event Catalog show response contains an invalid price multiplier");
        }
    }

    private void validateCatalogSeatTemplate(UUID expectedScreenId, CatalogSeatTemplateDto template) {
        if (template.screenId() == null || !template.screenId().equals(expectedScreenId)) {
            throw new DownstreamServiceException("Event Catalog seat template is missing or belongs to a different screen");
        }
        if (isBlankOrExceeds(template.seatTier(), MAX_SEAT_TIER_LENGTH)) {
            throw new DownstreamServiceException("Event Catalog seat template is missing valid seatTier");
        }
        if (template.defaultPrice() == null || template.defaultPrice().compareTo(BigDecimal.ZERO) < 0) {
            throw new DownstreamServiceException("Event Catalog seat template contains missing or negative price");
        }
    }

    private boolean isBlankOrExceeds(String value, int maxLength) {
        return value == null || value.isBlank() || value.trim().length() > maxLength;
    }

    private void validateShowBookable(CatalogShowDto show) {
        if (!"SCHEDULED".equalsIgnoreCase(show.status())) {
            throw new BadRequestException("SHOW_NOT_AVAILABLE", "Show is not open for booking");
        }
        if (show.startTime() == null || !show.startTime().isAfter(Instant.now())) {
            throw new BadRequestException("SHOW_ALREADY_STARTED", "Cannot book seats for a past or already started show");
        }
    }

    private void enforceOwnership(Booking booking, UUID actorUserId, boolean isAdmin) {
        if (!isAdmin && !booking.getUserId().equals(actorUserId)) {
            throw new ForbiddenException("You do not have permission to access this booking");
        }
    }

    private String generateUniqueReference() {
        String datePart = REF_DATE_FORMAT.format(Instant.now());
        for (int attempt = 0; attempt < 5; attempt++) {
            String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 8).toUpperCase(Locale.ROOT);
            String candidate = "SCR-" + datePart + "-" + suffix;
            if (!bookingRepository.existsByBookingReference(candidate)) {
                return candidate;
            }
        }
        throw new IllegalStateException("Unable to generate unique booking reference");
    }
}
