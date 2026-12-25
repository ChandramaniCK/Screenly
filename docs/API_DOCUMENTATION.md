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
| `POST` | `/api/bookings/{bookingId}/cancel` | Owner or `ADMIN` | Optional `{ reason? }` (max 255 chars) | `200 OK` — `ApiResponse<BookingResponse>`; `409 PAYMENT_CONFIRMATION_IN_PROGRESS` / `BOOKING_ALREADY_CONFIRMED` if payment confirmation is in flight or completed |

### Gateway Access Control for `/api/inventory/**` & Internal Booking-to-Inventory Path

- **External clients through `api-gateway`**: Only `GET /api/inventory/shows/**` is publicly permitted. Any request (`GET`, `POST`, `PUT`, `PATCH`, `DELETE`) to `/api/inventory/reservations/**` or any other non-public `/api/inventory/**` path is blocked at `api-gateway` with HTTP `403 FORBIDDEN`, regardless of whether the caller is unauthenticated, `USER`, or `ADMIN`. Ambiguous or traversal paths (dot segments, encoded traversal/separators, backslashes, duplicate slashes, matrix parameters) are rejected fail-closed with HTTP `400 BAD_REQUEST`.
- **Note on Phase 1–2 Services**: `api-gateway` signs `X-Internal-Auth` for all authenticated downstream routes; `booking-service` verifies `X-Internal-Auth`, whereas `user-service` (`8081`) and `event-catalog-service` (`8082`) currently rely on network isolation behind `api-gateway` and do not yet validate `X-Internal-Auth` directly.
- **Internal `booking-service` -> `seat-inventory-service` calls**: Performed over the private internal service endpoint (`INVENTORY_SERVICE_HOST`:`INVENTORY_SERVICE_PORT`), outside database transactions, never through public user JWTs.

### Reservation Coordination Modes & Phase 4 Inventory Contract

- **`SYNC_HTTP` (default)**: `booking-service` persists `PENDING_SEAT_LOCK` without queuing `SeatReservationRequestedEvent` or `BookingCreatedEvent`, invokes `POST /api/inventory/reservations` outside any DB transaction, transitions to `AWAITING_PAYMENT` + enqueues `BookingCreatedEvent` (lifecycle fact) on success, or marks `FAILED` on `400`/`404`/`409` with zero reservation events left in the outbox.
- **`ASYNC_EVENT`**: `booking-service` persists `PENDING_SEAT_LOCK` + enqueues `SeatReservationRequestedEvent` on `screenly.booking.seat-reservation-requested`, and awaits `SeatsReservedEvent` / `SeatsReservationFailedEvent` from `seat-inventory-service` before emitting `BookingCreatedEvent`.

| Method | Path | Headers | Request Body | Response |
| :--- | :--- | :--- | :--- | :--- |
| `POST` | `/api/inventory/reservations` | `X-Internal-Service`, `X-Internal-Service-Auth`, `Idempotency-Key`, `X-Correlation-Id` | `{ bookingId, showId, seatNumbers, ttlSeconds? }` | `201 Created` on initial lock, `200 OK` on idempotent replay — `ApiResponse<SeatReservationResponse>` (`{ bookingId, showId, status: "RESERVED\|CONFIRMED\|...", reservedSeats, lockExpiresAt }`); `409 SEATS_UNAVAILABLE` / `SHOW_CANCELLED` / `IDEMPOTENCY_KEY_REUSED`, `400`, `404`, `5xx`/timeout → ambiguous outcome |
| `GET` | `/api/inventory/reservations/{bookingId}` | `X-Internal-Service`, `X-Internal-Service-Auth`, `X-Correlation-Id` | — | `200 OK` — `ApiResponse<SeatReservationResponse>` (`status: "RESERVED\|RELEASED\|EXPIRED\|CONFIRMED"`); `404` → distinct `NOT_FOUND`; `5xx`/timeout/malformed → retryable `DownstreamServiceException` (`503`) |
| `POST` | `/api/inventory/reservations/{bookingId}/confirm` | `X-Internal-Service`, `X-Internal-Service-Auth`, `X-Correlation-Id` | Optional `{ transactionReference? }` | `200 OK` — `ApiResponse<SeatReservationResponse>` (`status: "CONFIRMED"`, seats `LOCKED -> BOOKED`); `404` if reservation absent; `409 RESERVATION_EXPIRED` / `RESERVATION_RELEASED` / `RESERVATION_STATE_CONFLICT` if no longer confirmable (`booking-service` transitions `AWAITING_PAYMENT`/`PENDING_SEAT_LOCK -> CONFIRMING_PAYMENT -> CONFIRMED` via durable `PAYMENT_CONFIRM` recovery and never silently drops mismatched payments) |
| `POST` | `/api/inventory/reservations/{bookingId}/release` | `X-Internal-Service`, `X-Internal-Service-Auth`, `Idempotency-Key` (client header optional), `X-Correlation-Id` | Optional `{ reason? }` | `200 OK` (`status: "RELEASED"` or idempotent replay for `RELEASED`/`EXPIRED`) → `RELEASED`; `404` → `ALREADY_ABSENT`; `409` → permanently confirmed (`BOOKING_ALREADY_CONFIRMED`, non-retryable); `400` → invalid request; `5xx`/timeout → retryable `503` |

---

## Phase 4 (Completed Phases 4.1–4.3): Seat Inventory Service Endpoints (`/api/inventory/**`)

### Public Availability Endpoint

| Method | Path | Role | Request / Query | Response |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/api/inventory/shows/{showId}/seats` | Public | Path `UUID` | `200 OK` — `ApiResponse<ShowSeatAvailabilityResponse>` (`showId`, `eventId`, `screenId`, `showStartTime`, `status`, `totalSeats`, `availableSeats`, `lockedSeats`, `bookedSeats`, `seats: [{ seatId, seatNumber, rowLabel, columnNumber, seatTier, price, status }]`); `404 RESOURCE_NOT_FOUND` if show inventory not materialized; `400 BAD_REQUEST` on malformed UUID |

- **Cancelled Show Semantics & Lifecycle Limitation**: Shows cancelled before or after materialization report `status: "CANCELLED"`, `availableSeats: 0`, and unlocked seats as `"UNAVAILABLE"` so cancelled shows never expose bookable seats. `POST /api/inventory/reservations` also rejects cancelled shows with `409 SHOW_CANCELLED`. Note that `event-catalog-service` does not yet publish a dedicated `ShowCancelledEvent` when an already-materialized show is later cancelled via `PUT /api/admin/catalog/shows/{showId}`; full real-time post-materialization cancellation sync remains a follow-up Catalog event contract.

### Internal Reservation Endpoints (`/api/inventory/reservations/**` — `ROLE_INTERNAL_SERVICE` Only)

| Method | Path | Required Role | Auth & Behavior Summary |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/inventory/reservations` | `ROLE_INTERNAL_SERVICE` | Acquires all-or-nothing Redis Lua seat locks (`screenly:seat-lock:{showId}:{seatNumber}`), commits authoritative `LOCKED` `show_seats` + `seat_reservations` + `seat_reservation_items` + `SeatsReservedEvent` outbox in PostgreSQL (releasing Redis keys on DB failure/rollback, and reconciling stale Redis keys when PostgreSQL already shows `RELEASED`/`EXPIRED`). |
| `GET` | `/api/inventory/reservations/{bookingId}` | `ROLE_INTERNAL_SERVICE` | Returns current reservation status (`RESERVED`, `CONFIRMED`, `RELEASED`, `EXPIRED`) and seat list from PostgreSQL (`404` if unknown). |
| `POST` | `/api/inventory/reservations/{bookingId}/confirm` | `ROLE_INTERNAL_SERVICE` | Transitions `RESERVED -> CONFIRMED` (`show_seats`: `LOCKED -> BOOKED`) before removing Redis locks; idempotent for already `CONFIRMED`; rejects expired/released/conflicting holds with `409`. |
| `POST` | `/api/inventory/reservations/{bookingId}/release` | `ROLE_INTERNAL_SERVICE` | Transitions `RESERVED -> RELEASED`, unlocks DB seats `LOCKED -> AVAILABLE`, deletes Redis keys only when owned by `bookingId` via Lua, succeeds idempotently if already `RELEASED`/`EXPIRED`, and refuses `CONFIRMED` reservations (`409`). |

### Security Boundary (`seat-inventory-service`)

- Only `GET /api/inventory/shows/**`, `/actuator/health`, and `/actuator/info` are permitted without authentication.
- `api-gateway` strips client-supplied `X-User-*`, `X-Internal-Auth`, `X-Internal-Service-Auth`, and `X-Internal-Service` headers before routing.
- `/api/inventory/reservations/**` requires `ROLE_INTERNAL_SERVICE` authenticated via `X-Internal-Service-Auth` + `X-Internal-Service` (signed by `InternalServiceAssertionService` over `serviceName`, `timestamp`, `httpMethod`, and canonical `requestPath` using HMAC-SHA256 with `SCREENLY_INTERNAL_SERVICE_SECRET` >= 32 bytes and constant-time comparison). `SeatInventoryClient` signs all sync, lookup, confirm, and release calls consistently and forwards `X-User-Id` only when user context exists for audit tracing; forwarded user headers alone never grant authentication (`401 UNAUTHORIZED` when missing, `403 FORBIDDEN` when presenting user auth without service auth).
- Private-network isolation and/or mTLS remain required between internal services (`booking-service`, `seat-inventory-service`, `payment-service`) to protect assertions within the short (`60s` + `15s` skew) validity window.

---

## Payment Endpoints (`/api/payments/**` — `payment-service` on `8085`)

### External User & Admin Endpoints (`/api/payments/**` — Requires Valid Gateway `X-Internal-Auth`)

| Method | Path | Role | Headers / Params | Response / Notes |
| :--- | :--- | :--- | :--- | :--- |
| `POST` | `/api/payments` | Owner `USER` or `ADMIN` | Required `Idempotency-Key` (max 128 chars, non-blank); Body `{ bookingId, paymentMethod, amount?, currency?, simulationScenario? }` (`CARD`, `UPI`, `NET_BANKING`, `WALLET`; test directives gated by `screenly.payment.simulated.allow-test-directives`) | `201 Created` (`SUCCEEDED` / `FAILED`), `202 Accepted` (`PROCESSING` on `ASYNC_PENDING` or `TIMEOUT`), `200 OK` (exact idempotent replay); `400` on missing/blank key or amount/currency mismatch; `403` non-owner; `404` unknown booking expectation; `409 IDEMPOTENCY_KEY_REUSED` / `PAYMENT_ALREADY_EXISTS` / `BOOKING_CANCELLED` / `BOOKING_EXPIRED` / `PAYMENT_WINDOW_EXPIRED`; `502` on provider protocol violation; `503` on provider outage when unpersisted |
| `GET` | `/api/payments` | `USER`, `ADMIN` | Query `?page=0&size=20&sortBy=createdAt&sortDir=desc` (`page >= 0`, `1 <= size <= 50`, allowlisted sort fields `createdAt`, `updatedAt`, `amount`, `status`) | `200 OK` — `ApiResponse<PageResponse<PaymentResponse>>`; `400` on invalid page/size/`INVALID_SORT` |
| `GET` | `/api/payments/{paymentId}` | Owner `USER` or `ADMIN` | Path UUID | `200 OK` — `ApiResponse<PaymentResponse>` (including `RefundResponse` when present); `403` non-owner; `404` |
| `GET` | `/api/payments/booking/{bookingId}` | Owner `USER` or `ADMIN` | Path UUID | `200 OK` — `ApiResponse<PaymentResponse>`; `403` non-owner; `404` |

### Internal Service & Callback Endpoints (`ROLE_INTERNAL_SERVICE` Only — Blocked Externally at Gateway)

| Method | Path | Auth & Headers | Response / Behavior Summary |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/payments/callbacks/provider` | `X-Internal-Service-Auth` + `X-Internal-Service` + `X-Provider-Signature` + `X-Provider-Timestamp` | Blocked externally at `api-gateway` (`403`). Verifies HMAC-SHA256 signature using unambiguous Base64url `v2` canonicalization (`v2.{ts}.{b64(callbackId)}...`; safe legacy `v1` without `.` delimiter optionally accepted via `SCREENLY_PAYMENT_CALLBACK_ALLOW_LEGACY_V1`, default `true`; max age `300s`, clock skew `15s`; startup fails fast if `SCREENLY_PAYMENT_CALLBACK_ENABLED=true` and secret `<32` bytes), deduplicates `(provider_name, callback_id)` via `ON CONFLICT DO NOTHING`, ignores late `FAILED` over `SUCCEEDED`, and routes late `SUCCEEDED` after `CANCELLED`/`EXPIRED`/`FAILED` to durable auto-refund without emitting `PaymentSuccessEvent`. `401` on invalid assertion or `INVALID_CALLBACK_SIGNATURE`. |
| `GET` | `/api/payments/internal/bookings/{bookingId}` | `X-Internal-Service-Auth` + `X-Internal-Service` | Blocked externally at `api-gateway` (`403`). Returns internal `PaymentStatusSummaryResponse` (expectation + payment + refund state). |
| `POST` | `/api/payments/internal/bookings/{bookingId}/refund` | `X-Internal-Service-Auth` + `X-Internal-Service` + optional `{ reason?, retryIfFailed? }` | Blocked externally at `api-gateway` (`403`). Ensures an idempotent `Refund` record exists and triggers immediate execution if `Payment` is `SUCCEEDED`. Returns honest status messages (`Refund already completed`, `Refund already in progress`, `Refund queued for processing`). Against a `FAILED` refund, returns `409 REFUND_FAILED_REQUIRES_RETRY` unless `retryIfFailed=true`, which safely resets `FAILED -> PENDING` with the same `idempotencyKey` and forces `verifyRefund` before re-issuing. |

---

## Upcoming Service Routes

| Service | Base Path | Auth | Planned Phase |
| :--- | :--- | :--- | :--- |
| `notification-service` | `/api/notifications/**` | `USER`, `ADMIN` | Phase 6 |
