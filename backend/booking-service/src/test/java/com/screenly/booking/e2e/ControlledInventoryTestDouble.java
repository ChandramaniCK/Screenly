package com.screenly.booking.e2e;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.screenly.booking.client.SeatReleaseRequest;
import com.screenly.booking.client.SeatReservationRequest;
import com.screenly.booking.client.SeatReservationResponse;
import com.screenly.common.dto.ApiResponse;
import com.screenly.common.dto.ErrorResponse;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Controlled HTTP test double representing ONLY the unimplemented Phase 4 Seat Inventory Service.
 * Allows end-to-end tests to verify real HTTP contract behavior for reserve, lookup, release,
 * transient failures, timeouts, conflicts, and Gateway route protection without building Inventory internals.
 */
public final class ControlledInventoryTestDouble implements AutoCloseable {

    public enum ReserveBehavior {
        SUCCEED,
        CONFLICT_409,
        TIMEOUT_AND_PERSIST_RESERVATION,
        SERVER_ERROR_503
    }

    public record RecordedRequest(
            String method,
            String path,
            String idempotencyKey,
            String correlationId,
            String body
    ) {
    }

    public record StoredReservation(
            UUID bookingId,
            UUID showId,
            String status,
            List<String> seats,
            Instant lockExpiresAt
    ) {
    }

    private final HttpServer server;
    private final ObjectMapper objectMapper;
    private final AtomicReference<ReserveBehavior> nextReserveBehavior = new AtomicReference<>(ReserveBehavior.SUCCEED);
    private final AtomicLong timeoutSleepMs = new AtomicLong(2200L);
    private final AtomicInteger remainingReleaseFailures = new AtomicInteger(0);
    private final Map<UUID, StoredReservation> reservations = new ConcurrentHashMap<>();
    private final List<RecordedRequest> recordedRequests = new CopyOnWriteArrayList<>();

    public ControlledInventoryTestDouble() {
        this.objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        try {
            this.server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed starting ControlledInventoryTestDouble", ex);
        }
        this.server.setExecutor(Executors.newCachedThreadPool());
        this.server.createContext("/api/inventory/", this::handleRequest);
        this.server.start();
    }

    public int getPort() {
        return server.getAddress().getPort();
    }

    public String getBaseUrl() {
        return "http://127.0.0.1:" + getPort();
    }

    public void reset() {
        nextReserveBehavior.set(ReserveBehavior.SUCCEED);
        timeoutSleepMs.set(2200L);
        remainingReleaseFailures.set(0);
        reservations.clear();
        recordedRequests.clear();
    }

    public void setReserveBehavior(ReserveBehavior behavior) {
        nextReserveBehavior.set(behavior);
    }

    public void setTimeoutSleepMs(long sleepMs) {
        timeoutSleepMs.set(sleepMs);
    }

    public void failNextReleases(int count) {
        remainingReleaseFailures.set(count);
    }

    public void putReservation(UUID bookingId, UUID showId, String status, List<String> seats, Instant lockExpiresAt) {
        reservations.put(bookingId, new StoredReservation(bookingId, showId, status, List.copyOf(seats), lockExpiresAt));
    }

    public StoredReservation getStoredReservation(UUID bookingId) {
        return reservations.get(bookingId);
    }

    public List<RecordedRequest> getRecordedRequests() {
        return List.copyOf(recordedRequests);
    }

    public List<RecordedRequest> getRequestsMatching(String method, String pathPrefix) {
        List<RecordedRequest> matches = new ArrayList<>();
        for (RecordedRequest req : recordedRequests) {
            if (req.method().equalsIgnoreCase(method) && req.path().startsWith(pathPrefix)) {
                matches.add(req);
            }
        }
        return matches;
    }

    private void handleRequest(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();
        String idempotencyKey = exchange.getRequestHeaders().getFirst("Idempotency-Key");
        String correlationId = exchange.getRequestHeaders().getFirst("X-Correlation-Id");
        String body = readBody(exchange.getRequestBody());

        recordedRequests.add(new RecordedRequest(method, path, idempotencyKey, correlationId, body));

        if ("POST".equalsIgnoreCase(method) && "/api/inventory/reservations".equals(path)) {
            handleReserve(exchange, body, correlationId);
            return;
        }
        if ("GET".equalsIgnoreCase(method) && path.startsWith("/api/inventory/reservations/")) {
            UUID bookingId = parseUuidSegment(path.substring("/api/inventory/reservations/".length()));
            handleLookup(exchange, bookingId, correlationId);
            return;
        }
        if ("POST".equalsIgnoreCase(method) && path.startsWith("/api/inventory/reservations/") && path.endsWith("/release")) {
            String rawId = path.substring("/api/inventory/reservations/".length(), path.length() - "/release".length());
            UUID bookingId = parseUuidSegment(rawId);
            handleRelease(exchange, bookingId, body, correlationId);
            return;
        }
        if ("GET".equalsIgnoreCase(method) && path.startsWith("/api/inventory/shows/")) {
            ApiResponse<Map<String, Object>> ok = ApiResponse.ok(
                    Map.of("showPath", path, "availableSeats", List.of("A1", "A2")),
                    "Public show availability served by test double",
                    correlationId
            );
            writeJson(exchange, 200, ok);
            return;
        }

        writeJson(exchange, 404, ErrorResponse.of(404, "NOT_FOUND", "Unknown inventory test double path", path, correlationId));
    }

    private void handleReserve(HttpExchange exchange, String body, String correlationId) throws IOException {
        ReserveBehavior behavior = nextReserveBehavior.get();
        if (behavior == ReserveBehavior.CONFLICT_409) {
            writeJson(exchange, 409, ErrorResponse.of(
                    409, "SEATS_UNAVAILABLE", "One or more seats already locked", "/api/inventory/reservations", correlationId));
            return;
        }
        if (behavior == ReserveBehavior.SERVER_ERROR_503) {
            writeJson(exchange, 503, ErrorResponse.of(
                    503, "SERVICE_UNAVAILABLE", "Inventory temporarily unavailable", "/api/inventory/reservations", correlationId));
            return;
        }

        SeatReservationRequest request = objectMapper.readValue(body, SeatReservationRequest.class);
        Instant lockExpiresAt = Instant.now().plusSeconds(request.ttlSeconds());
        reservations.put(request.bookingId(), new StoredReservation(
                request.bookingId(),
                request.showId(),
                "RESERVED",
                request.seatNumbers(),
                lockExpiresAt
        ));

        if (behavior == ReserveBehavior.TIMEOUT_AND_PERSIST_RESERVATION) {
            try {
                Thread.sleep(timeoutSleepMs.get());
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }

        SeatReservationResponse payload = new SeatReservationResponse(
                request.bookingId(),
                request.showId(),
                "RESERVED",
                request.seatNumbers(),
                lockExpiresAt
        );
        writeJson(exchange, 201, ApiResponse.ok(payload, "Seats temporarily locked", correlationId));
    }

    private void handleLookup(HttpExchange exchange, UUID bookingId, String correlationId) throws IOException {
        if (bookingId == null) {
            writeJson(exchange, 400, ErrorResponse.of(400, "BAD_REQUEST", "Invalid booking id", "/api/inventory/reservations", correlationId));
            return;
        }
        StoredReservation reservation = reservations.get(bookingId);
        if (reservation == null) {
            writeJson(exchange, 404, ErrorResponse.of(404, "NOT_FOUND", "Reservation not found", "/api/inventory/reservations/" + bookingId, correlationId));
            return;
        }
        SeatReservationResponse payload = new SeatReservationResponse(
                reservation.bookingId(),
                reservation.showId(),
                reservation.status(),
                reservation.seats(),
                reservation.lockExpiresAt()
        );
        writeJson(exchange, 200, ApiResponse.ok(payload, "Reservation status retrieved", correlationId));
    }

    private void handleRelease(HttpExchange exchange, UUID bookingId, String body, String correlationId) throws IOException {
        if (bookingId == null) {
            writeJson(exchange, 400, ErrorResponse.of(400, "BAD_REQUEST", "Invalid booking id", "/api/inventory/reservations", correlationId));
            return;
        }
        if (remainingReleaseFailures.getAndUpdate(v -> v > 0 ? v - 1 : 0) > 0) {
            writeJson(exchange, 503, ErrorResponse.of(
                    503, "SERVICE_UNAVAILABLE", "Simulated release failure", "/api/inventory/reservations/" + bookingId + "/release", correlationId));
            return;
        }
        if (body != null && !body.isBlank()) {
            objectMapper.readValue(body, SeatReleaseRequest.class);
        }
        StoredReservation existing = reservations.get(bookingId);
        if (existing == null) {
            writeJson(exchange, 404, ErrorResponse.of(404, "NOT_FOUND", "Reservation already absent", "/api/inventory/reservations/" + bookingId + "/release", correlationId));
            return;
        }
        if ("CONFIRMED".equalsIgnoreCase(existing.status())) {
            writeJson(exchange, 409, ErrorResponse.of(409, "CONFLICT", "Reservation already confirmed", "/api/inventory/reservations/" + bookingId + "/release", correlationId));
            return;
        }
        reservations.put(bookingId, new StoredReservation(
                existing.bookingId(),
                existing.showId(),
                "RELEASED",
                existing.seats(),
                existing.lockExpiresAt()
        ));
        writeJson(exchange, 200, ApiResponse.ok(null, "Seats released", correlationId));
    }

    private UUID parseUuidSegment(String raw) {
        try {
            return UUID.fromString(raw);
        } catch (IllegalArgumentException ex) {
            return null;
        }
    }

    private String readBody(InputStream stream) throws IOException {
        byte[] bytes = stream.readAllBytes();
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private void writeJson(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] json = objectMapper.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, json.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(json);
        }
    }

    @Override
    public void close() {
        server.stop(0);
    }
}
