# API Documentation — Screenly

All external client traffic enters through **API Gateway (`http://localhost:8080`)**.

---

## Standard Response Envelopes

### Success (`ApiResponse<T>`)
```json
{
  "success": true,
  "message": "Operation successful",
  "data": {},
  "timestamp": "2026-12-12T00:00:00Z",
  "traceId": "c1f8b92e-..."
}
```

### Error (`ErrorResponse`)
```json
{
  "status": 400,
  "errorCode": "VALIDATION_FAILED",
  "message": "Request validation failed",
  "path": "/api/auth/register",
  "timestamp": "2026-12-12T00:00:00Z",
  "traceId": "c1f8b92e-...",
  "validationErrors": {
    "email": "Email must be valid"
  }
}
```

---

## Phase 1: User Service & API Gateway Endpoints

Default seeded development admin (when `screenly.admin.seed-enabled=true` and `SCREENLY_ADMIN_PASSWORD` is configured):
- Email configured via `SCREENLY_ADMIN_EMAIL` (default `admin@screenly.dev`)

### Authentication (`/api/auth/**` — Public)

| Method | Path | Request Body | Response (`200`/`201`) |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/auth/register` | `{ fullName, email, password, phone?, preferredCity? }` | `201 Created` — `ApiResponse<AuthResponse>` (`accessToken`, `tokenType`, `expiresInMs`, `user`) |
| `POST` | `/api/auth/login` | `{ email, password }` | `200 OK` — `ApiResponse<AuthResponse>` |

### User Profiles & Directory (`/api/users/**` — Authenticated)

| Method | Path | Role | Request / Query | Response |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/api/users/me` | `USER`, `ADMIN` | — | `200 OK` — `ApiResponse<UserProfileResponse>` |
| `PUT` | `/api/users/me` | `USER`, `ADMIN` | `{ fullName, phone?, preferredCity? }` | `200 OK` — `ApiResponse<UserProfileResponse>` |
| `GET` | `/api/users` | `ADMIN` | `?page=0&size=20` | `200 OK` — `ApiResponse<PageResponse<UserProfileResponse>>` |
| `GET` | `/api/users/{id}` | `ADMIN` | Path `UUID` | `200 OK` — `ApiResponse<UserProfileResponse>` |

---

## Phase 2: Event Catalog Service Endpoints

### Public Catalog (`/api/catalog/**` — Public)

| Method | Path | Query / Params | Response |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/catalog/cities` | — | `200 OK` — `ApiResponse<List<CityResponse>>` (cached in Redis) |
| `GET` | `/api/catalog/venues` | `?city=` | `200 OK` — `ApiResponse<List<VenueResponse>>` |
| `GET` | `/api/catalog/venues/{venueId}/screens` | Path `UUID` | `200 OK` — `ApiResponse<List<ScreenResponse>>` |
| `GET` | `/api/catalog/screens/{screenId}/seats` | Path `UUID` | `200 OK` — `ApiResponse<List<SeatTemplateResponse>>` |
| `GET` | `/api/catalog/events` | `?city=&category=&date=YYYY-MM-DD&q=&page=0&size=20&sortBy=createdAt&sortDir=desc` | `200 OK` — `ApiResponse<PageResponse<EventResponse>>` |
| `GET` | `/api/catalog/events/{eventId}` | Path `UUID` | `200 OK` — `ApiResponse<EventResponse>` (cached in Redis) |
| `GET` | `/api/catalog/events/{eventId}/shows` | `?city=&date=YYYY-MM-DD&venueId=` | `200 OK` — `ApiResponse<List<ShowResponse>>` (cached in Redis) |
| `GET` | `/api/catalog/shows` | `?city=&date=YYYY-MM-DD&venueId=&eventId=` | `200 OK` — `ApiResponse<List<ShowResponse>>` |
| `GET` | `/api/catalog/shows/{showId}` | Path `UUID` | `200 OK` — `ApiResponse<ShowResponse>` |

### Admin Catalog (`/api/admin/catalog/**` — `ADMIN` Role Required)

| Method | Path | Request Body | Response |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/admin/catalog/cities` | — | `200 OK` — `ApiResponse<List<CityResponse>>` |
| `POST` | `/api/admin/catalog/cities` | `{ name, state }` | `201 Created` — `ApiResponse<CityResponse>` |
| `PUT` | `/api/admin/catalog/cities/{cityId}` | `{ name, state, active }` | `200 OK` — `ApiResponse<CityResponse>` |
| `DELETE` | `/api/admin/catalog/cities/{cityId}` | — | `200 OK` — Deactivates if venues exist, deletes otherwise |
| `POST` | `/api/admin/catalog/venues` | `{ cityId, name, address }` | `201 Created` — `ApiResponse<VenueResponse>` |
| `PUT` | `/api/admin/catalog/venues/{venueId}` | `{ cityId, name, address }` | `200 OK` — `ApiResponse<VenueResponse>` |
| `POST` | `/api/admin/catalog/screens` | `{ venueId, name, rows, seatsPerRow, regularPrice, premiumPrice, vipPrice }` | `201 Created` — `ApiResponse<ScreenResponse>` |
| `PUT` | `/api/admin/catalog/screens/{screenId}` | `{ name }` | `200 OK` — `ApiResponse<ScreenResponse>` |
| `PUT` | `/api/admin/catalog/screens/{screenId}/seats` | `{ seats: [{ seatNumber, rowLabel, columnNumber, seatTier, defaultPrice }] }` | `200 OK` — `ApiResponse<List<SeatTemplateResponse>>` |
| `POST` | `/api/admin/catalog/events` | `{ title, category, description, language, durationMinutes, ageRating, posterUrl?, basePrice }` | `201 Created` — `ApiResponse<EventResponse>` |
| `PUT` | `/api/admin/catalog/events/{eventId}` | `{ title, category, description, language, durationMinutes, ageRating, posterUrl?, basePrice, status }` | `200 OK` — `ApiResponse<EventResponse>` |
| `DELETE` | `/api/admin/catalog/events/{eventId}` | — | `200 OK` — Archives event (`ARCHIVED`) |
| `POST` | `/api/admin/catalog/shows` | `{ eventId, screenId, startTime, priceMultiplier? }` | `201 Created` — `ApiResponse<ShowResponse>` (+ Outbox `ShowCreatedEvent`) |
| `PUT` | `/api/admin/catalog/shows/{showId}` | `{ startTime, priceMultiplier, status }` | `200 OK` — `ApiResponse<ShowResponse>` |

---

## Phase 3: Booking Service Endpoints (`/api/bookings/**` — Authenticated `USER`, `ADMIN`)

All Booking Service endpoints authenticate requests via Gateway-injected identity headers (`X-User-Id`, `X-User-Email`, `X-User-Role`) paired with the HMAC-SHA256 signed `X-Internal-Auth` assertion verified by `GatewayHeaderAuthFilter` (direct requests lacking a valid signed assertion receive `401 INVALID_INTERNAL_AUTH`). `X-Correlation-Id` values must match `^[A-Za-z0-9_-]{1,128}$` (invalid or CRLF-containing values are replaced with generated UUIDs). Client-supplied user IDs, seat prices, or total amounts are never trusted.

| Method | Path | Role | Request / Query | Response |
| :--- | :--- | :--- | :--- | :--- |
| `POST` | `/api/bookings` | `USER`, `ADMIN` | Header `Idempotency-Key` (optional, max 128 chars); Body `{ showId, seatNumbers }` (`1..10` seats) | `201 Created` on initial creation, `200 OK` on idempotent replay — `ApiResponse<BookingResponse>`; `400` on invalid seat/past show/oversized `Idempotency-Key`; `404` if show not found; `409 IDEMPOTENCY_KEY_REUSED` if key reused with different payload; `409 BOOKING_STATE_CONFLICT` if cancelled/expired mid-flight; `429 ACTIVE_BOOKING_LIMIT_EXCEEDED` when user reaches `screenly.booking.max-active-per-user` (default `3` across `PENDING_SEAT_LOCK` and `AWAITING_PAYMENT`); `503` if Catalog returns invalid/incomplete show or seat metadata or Inventory fails/times out |
| `GET` | `/api/bookings` | `USER`, `ADMIN` | `?page=0&size=20&sortBy=createdAt&sortDir=desc` (`page >= 0`, `1 <= size <= 50`; allowed `sortBy`: `createdAt`, `updatedAt`, `showStartTime`, `status`; `sortDir`: `asc`, `desc`) | `200 OK` — `ApiResponse<PageResponse<BookingResponse>>`; `400 VALIDATION_FAILED` / `INVALID_PAGINATION` / `INVALID_SORT` on invalid parameters |
| `GET` | `/api/bookings/{bookingId}` | Owner or `ADMIN` | Path `UUID` | `200 OK` — `ApiResponse<BookingResponse>` |
| `GET` | `/api/bookings/reference/{bookingReference}` | Owner or `ADMIN` | Path `String` (`^[A-Za-z0-9-]+$`, max 32 chars, e.g. `SCR-20261214-...`) | `200 OK` — `ApiResponse<BookingResponse>` |
| `POST` | `/api/bookings/{bookingId}/cancel` | Owner or `ADMIN` | Optional `{ reason? }` (max 255 chars) | `200 OK` — `ApiResponse<BookingResponse>` |

### Gateway Access Control for `/api/inventory/**` & Internal Booking-to-Inventory Path

- **External clients through `api-gateway`**: Only `GET /api/inventory/shows/**` is publicly permitted. Any request (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`) to `/api/inventory/reservations/**` or any other non-public `/api/inventory/**` path is blocked at `api-gateway` with HTTP `403 FORBIDDEN`, regardless of whether the caller is unauthenticated, `USER`, or `ADMIN`. Ambiguous or traversal paths (dot segments, encoded traversal/separators, backslashes, duplicate slashes, matrix parameters) are rejected fail-closed with HTTP `400 BAD_REQUEST`.
- **Note on Phase 1–2 Services**: `api-gateway` signs `X-Internal-Auth` for all authenticated downstream routes; `booking-service` verifies `X-Internal-Auth`, whereas `user-service` (`8081`) and `event-catalog-service` (`8082`) currently rely on network isolation behind `api-gateway` and do not yet validate `X-Internal-Auth` directly.
- **Internal `booking-service` -> `seat-inventory-service` calls**: Performed over the private internal service endpoint (`INVENTORY_SERVICE_HOST`:`INVENTORY_SERVICE_PORT`), outside database transactions, never through public user JWTs.

### Reservation Coordination Modes & Phase 4 Inventory Contract

- **`SYNC_HTTP` (default)**: `booking-service` persists `PENDING_SEAT_LOCK` without queuing `SeatReservationRequestedEvent` or `BookingCreatedEvent`, invokes `POST /api/inventory/reservations` outside any DB transaction, transitions to `AWAITING_PAYMENT` + enqueues `BookingCreatedEvent` (lifecycle fact) on success, or marks `FAILED` on `400`/`404`/`409` with zero reservation events left in the outbox.
- **`ASYNC_EVENT`**: `booking-service` persists `PENDING_SEAT_LOCK` + enqueues `SeatReservationRequestedEvent` on `screenly.booking.seat-reservation-requested`, and awaits `SeatsReservedEvent` / `SeatsReservationFailedEvent` from `seat-inventory-service` before emitting `BookingCreatedEvent`.

| Method | Path | Headers | Request Body | Response |
| :--- | :--- | :--- | :--- | :--- |
| `POST` | `/api/inventory/reservations` | `Idempotency-Key`, `X-Correlation-Id` | `{ bookingId, showId, seatNumbers, ttlSeconds }` | `200`/`201` — `{ bookingId, showId, status: "RESERVED", reservedSeats, lockExpiresAt }` (`409` conflict, `400` bad request, `404` show not found, `5xx`/timeout → ambiguous outcome) |
| `GET` | `/api/inventory/reservations/{bookingId}` | `X-Correlation-Id` | — | `200 OK` — `{ bookingId, showId, status: "RESERVED\|RELEASED\|EXPIRED\|CONFIRMED", reservedSeats, lockExpiresAt }`; `404 Not Found` → distinct `NOT_FOUND`; `5xx`/timeout/malformed → retryable `DownstreamServiceException` (`503`) |
| `POST` | `/api/inventory/reservations/{bookingId}/release` | `Idempotency-Key`, `X-Correlation-Id` | `{ reason }` | `200 OK` → `RELEASED`; `404 Not Found` → `ALREADY_ABSENT`; `409 Conflict` → permanently confirmed (non-retryable); `400` → invalid request; `5xx`/timeout → retryable `503` |

---

## Upcoming Service Routes

| Service | Base Path | Auth | Planned Phase |
| :--- | :--- | :--- | :--- |
| `seat-inventory-service` | `/api/inventory/shows/**` (`GET` only) | Public (seat map); `/api/inventory/reservations/**` blocked at Gateway (`403`) | Phase 4 |
| `payment-service` | `/api/payments/**` | `USER`, `ADMIN` | Phase 5 |
| `notification-service` | `/api/notifications/**` | `USER`, `ADMIN` | Phase 6 |
