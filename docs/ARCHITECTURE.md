# System Architecture — Screenly

## 1. Microservices Architecture Overview

Screenly is an event-driven microservices platform built with **Java 21**, **Spring Boot 3.4.x**, **Spring Cloud Gateway 2024.0.x**, **PostgreSQL 16**, **Apache Kafka (KRaft)**, **Redis 7**, and **React + TypeScript + Vite**.

```text
                       ┌──────────────────────────────────────┐
                       │   React + TypeScript + Vite (:5173)  │
                       └──────────────────┬───────────────────┘
                                          │ HTTPS / REST (JSON + JWT)
                                          ▼
                       ┌──────────────────────────────────────┐
                       │    API Gateway (:8080) [WebFlux]     │
                       │  CORS · JWT Filter · X-Correlation-Id│
                       └──┬─────┬──────┬───────┬──────┬─────┬─┘
                          │     │      │       │      │     │
        ┌─────────────────┘     │      │       │      │     └──────────────────┐
        ▼                       ▼      │       ▼      ▼                        ▼
┌──────────────┐  ┌──────────────────┐ │ ┌───────────┐ ┌─────────────┐ ┌────────────────┐
│ User Service │  │  Event Catalog   │ │ │  Booking  │ │   Payment   │ │  Notification  │
│   (:8081)    │  │  Service (:8082) │ │ │  (:8083)  │ │   (:8085)   │ │    (:8086)     │
└──────┬───────┘  └────────┬─────────┘ │ └─────┬─────┘ └──────┬──────┘ └───────┬────────┘
       │                   │           ▼       │              │                │
       ▼                   ▼    ┌──────────────┴───┐          │                ▼
 [screenly_users]  [screenly_catalog]  Seat        │          │         [screenly_
                      + Redis Cache   Inventory    │          │         notifications]
                                       (:8084)     │          │           + Mailpit
                                         │         │          │             SMTP
                                         ▼         │          │
                                  [screenly_       │          │
                                   inventory]      │          │
                                  + Redis Locks    │          │
                                                   │          │
       ┌───────────────────────────────────────────┴──────────┴────────────────┘
       │                   Apache Kafka (KRaft :9092) + DLTs
       │         (Transactional Outbox + Idempotent Consumers + Retries)
       └────────────────────────────────────────────────────────────────────────
```

---

## 2. Service Responsibilities

| Service | Port | Core Responsibilities |
| :--- | :--- | :--- |
| **API Gateway** (`api-gateway`) | `8080` | Single external entry point. Handles CORS, request routing, JWT signature validation, RBAC & internal-route pre-checks (blocks external `/api/inventory/**` except `GET /api/inventory/shows/**`, `/api/payments/internal/**`, and `/api/payments/callbacks/**`), sanitized correlation ID injection (`X-Correlation-Id`), identity header stripping/propagation (`X-User-Id`, `X-User-Email`, `X-User-Role`, `X-Internal-Service-*`), and HMAC-SHA256 internal identity assertion signing (`X-Internal-Auth`). |
| **User Service** (`user-service`) | `8081` | User registration, login, BCrypt password hashing, JWT issuance, profile retrieval/update, and role management (`USER`, `ADMIN`). |
| **Event Catalog Service** (`event-catalog-service`) | `8082` | CRUD for movies, comedy shows, concerts, theatre performances, and live events; manages cities, venues, screens/halls, seat layout templates, and show timings; search & filter by city, category, and date; Redis read caching; emits `ShowCreatedEvent`. |
| **Booking Service** (`booking-service`) | `8083` | Booking creation, unique booking reference generation (`SCR-YYYYMMDD-XXXXXXXX`), `Idempotency-Key` enforcement, advisory-lock per-user active booking quota (`429`), Saga state tracking (`PENDING_SEAT_LOCK` → `AWAITING_PAYMENT` → `CONFIRMING_PAYMENT` → `CONFIRMED` / `CANCELLED` / `FAILED` / `EXPIRED`), `SYNC_HTTP` & `ASYNC_EVENT` reservation coordination, lease-based outbox relay, expiry sweeper, durable `SEAT_RELEASE` / `PAYMENT_CONFIRM` / `PAYMENT_RECONCILE` / `PAYMENT_REFUND` recovery (`PaymentClient` unidirectional internal call to `payment-service`), and stale `PENDING_SEAT_LOCK` reconciliation. |
| **Seat Inventory Service** (`seat-inventory-service`) | `8084` *(Phase 4)* | Maintains per-show seat availability (`AVAILABLE`, `LOCKED`, `BOOKED`), materializes shows from `ShowCreatedEvent` + Event Catalog, enforces 5-minute atomic Redis Lua seat locks backed by PostgreSQL `V1` state, runs lease-safe Kafka outbox & expiration sweeper (`FOR UPDATE SKIP LOCKED`), confirms seats (`LOCKED` -> `BOOKED`), and releases seats on failure/cancellation/expiry. |
| **Payment Service** (`payment-service`) | `8085` *(Phase 5)* | Manages idempotent payment initiation (`PaymentGatewayProvider` abstraction with deterministic `SimulatedPaymentGatewayProvider`, zero prod credentials, test directives default `false`), consumes `BookingCreatedEvent` + out-of-order `BookingCancelledEvent` / `BookingExpiredEvent` / `SeatsExpiredEvent` into `payment_expectations`, enforces one logical payment per booking, verifies Base64url `v2` (and safe legacy `v1`) signed provider callbacks (`X-Provider-Signature` HMAC-SHA256, secret validated at startup when callbacks enabled), reconciles stale `INITIATED` (`45s` grace) / `PROCESSING` payments, routes late provider `SUCCEEDED` after `FAILED`/terminal straight to atomic auto-refund without emitting `PaymentSuccessEvent`, executes durable automatic refunds with `verifyRefund` final-attempt crash recovery (`PaymentRefundScheduler`), and emits `PaymentSuccessEvent`, `PaymentFailedEvent`, and `PaymentRefundedEvent` via `lockedUntil`-fenced `PaymentOutboxRelay`. |
| **Notification Service** (`notification-service`) | `8086` *(Phase 6 pending)* | Generates ticket confirmation payloads/codes and sends booking confirmation and payment failure emails asynchronously via SMTP (Mailpit in dev), decoupled from booking transactions. |

**Implemented vs. Deferred Scope**: `api-gateway`, `user-service`, `event-catalog-service`, `booking-service` (`V1`–`V6`), `seat-inventory-service` (`V1`), and `payment-service` (`V1`, Phase 5 + critical audit remediation) are implemented and verified end-to-end. `PAYMENT_CONFIRM` retry exhaustion now schedules durable `PAYMENT_RECONCILE` to self-heal (`CONFIRMING_PAYMENT -> CONFIRMED`) or finalize failure/expiry with durable `PAYMENT_REFUND`. Remaining tracked follow-ups from Phase 4: (1) `event-catalog-service` does not yet emit a `ShowCancelledEvent` for post-materialization show cancellations; (2) `seat-inventory-service` Redis pre-commit lock TTL (`15s`) can expire during unusually slow (`>15s`) DB commits (PostgreSQL remains authoritative). `notification-service` (Phase 6), `frontend/` (Phase 7), and MinIO poster/media storage remain planned.

---

## 3. Inter-Service Communication (REST vs Kafka)

### Synchronous REST (External Client → Gateway → Services)
- Used for direct synchronous calls where external client feedback or low-latency internal service queries are required:
  - Auth & profile operations (`user-service`)
  - Browsing/searching cities, events, shows, and admin catalog management (`event-catalog-service`)
  - Public read-only live seat availability lookup (`GET /api/inventory/shows/**` via `api-gateway`)
  - Initiating a booking (`POST /api/bookings`), polling/fetching booking details (`GET /api/bookings/{id}`), cancelling a booking (`booking-service`)
  - Submitting a payment (`POST /api/payments`) and checking payment status (`payment-service`)
  - Viewing user notification/ticket records (`notification-service`)
- **Internal Service-to-Service Path**: Internal reservation, lookup, and release routes (`/api/inventory/reservations/**`, outside public `GET /api/inventory/shows/**`), internal payment summary/refund routes (`/api/payments/internal/**`), and webhook callback routes (`/api/payments/callbacks/**`) are blocked externally at `api-gateway` (`403 FORBIDDEN` when authenticated, `401 UNAUTHORIZED` without JWT) and protected downstream by `ROLE_INTERNAL_SERVICE` (`X-Internal-Service-Auth`). `booking-service` calls `seat-inventory-service` directly over the internal Docker/service network (`INVENTORY_SERVICE_HOST`:`INVENTORY_SERVICE_PORT`).
- **Rule**: Services do **not** chain synchronous REST calls during DB transactions. Catalog reads, reservation/release HTTP calls, and recovery lookups execute outside database transactions.

### Asynchronous Kafka Events (Service ↔ Service)
- Used for cross-service state propagation and asynchronous Saga orchestration:
  - Catalog → Inventory (`ShowCreatedEvent` on `screenly.catalog.show-created`)
  - Booking ↔ Inventory:
    - `ASYNC_EVENT` reservation trigger: `SeatReservationRequestedEvent` (`screenly.booking.seat-reservation-requested`) → `SeatsReservedEvent` / `SeatsReservationFailedEvent`
    - Lifecycle & compensation events: `BookingCreatedEvent` (emitted upon entering `AWAITING_PAYMENT`), `SeatsExpiredEvent`, `BookingCancelledEvent`, `BookingExpiredEvent`
  - Payment → Inventory & Booking & Notification (`PaymentSuccessEvent`, `PaymentFailedEvent`, `PaymentRefundedEvent`)
  - Booking → Notification *(Phase 6)* (`BookingConfirmedEvent`, `BookingCancelledEvent`, `BookingExpiredEvent`)

---

## 4. Booking Lifecycle (Seat Selection to Ticket Confirmation)

1. **Browse & Select Show**: User chooses city, event (movie/concert/comedy/theatre/live event), date, and showtime via `event-catalog-service`.
2. **View Seat Map**: Frontend calls `GET /api/inventory/shows/{showId}/seats` to inspect `AVAILABLE`, `LOCKED`, `BOOKED`, and (`CANCELLED`-show) `UNAVAILABLE` seats.
3. **Create Booking & Acquire 5-Min Seat Lock**: User selects seats and submits `POST /api/bookings` (optional `Idempotency-Key`). `booking-service` fetches authoritative show/seat pricing from `event-catalog-service` via HTTP outside DB transactions, enforces the per-user active booking quota (`pg_advisory_xact_lock`, default max `3`), persists `Booking` (`PENDING_SEAT_LOCK`, `expiresAt = now + 5m`), and coordinates Inventory according to `screenly.inventory.reservation-mode`:
   - **`SYNC_HTTP` (default)**: `booking-service` calls `POST /api/inventory/reservations` outside any DB transaction, transitions `PENDING_SEAT_LOCK` → `AWAITING_PAYMENT`, atomically writes `BookingCreatedEvent` to `outbox_events`, and returns `201 Created`. On `409`/`400`/`404` rejections, it marks `FAILED` without leaving reservation triggers in `outbox_events`; on ambiguous `5xx`/timeouts, it marks `FAILED` and schedules durable `SEAT_RELEASE` compensation.
   - **`ASYNC_EVENT`**: `booking-service` atomically writes `SeatReservationRequestedEvent` (`screenly.booking.seat-reservation-requested`) and returns `201 Created` (`PENDING_SEAT_LOCK`). When `seat-inventory-service` emits `SeatsReservedEvent`, `BookingSagaConsumer` transitions `PENDING_SEAT_LOCK` → `AWAITING_PAYMENT` (or triggers immediate compensating release if already `CANCELLED`/`EXPIRED`/`FAILED`) and enqueues `BookingCreatedEvent`.
4. **Payment Window Opens**: `booking-service` is in `AWAITING_PAYMENT` and emits `BookingCreatedEvent` (`screenly.booking.created`) across **both** `SYNC_HTTP` and `ASYNC_EVENT` modes. `payment-service` (`PaymentBookingConsumer`) consumes `BookingCreatedEvent` (as well as out-of-order `BookingCancelledEvent`, `BookingExpiredEvent`, and `SeatsExpiredEvent`) into `payment_expectations`. Frontend shows the 5-minute countdown timer and payment screen.
5. **Payment Execution**: User submits payment (`POST /api/payments` with required `Idempotency-Key` and optional verification `amount`/`currency`). `payment-service` persists `INITIATED` (`TX1`), invokes `PaymentGatewayProvider` outside DB transactions, and commits `SUCCEEDED` (`201 Created` + `PaymentSuccessEvent`), `PROCESSING` (`202 Accepted` on `ASYNC_PENDING` or `TIMEOUT`, resolved via signed `POST /api/payments/callbacks/provider` or `PaymentReconciliationScheduler`), or `FAILED` (`201 Created` + `PaymentFailedEvent`). If cancelled or expired before/during payment completion, `payment-service` refuses new charges (`409`) or records a durable auto-refund (`RefundStatus.PENDING` -> `SUCCEEDED` + `PaymentRefundedEvent`) without overwriting settled `PaymentStatus.SUCCEEDED`.
6. **Confirmation & Ticket Delivery**:
   - On `PaymentSuccessEvent`, `booking-service` acquires a PostgreSQL row lock (`FOR UPDATE`), transitions `AWAITING_PAYMENT` / `PENDING_SEAT_LOCK` → `CONFIRMING_PAYMENT`, and leases a durable `PAYMENT_CONFIRM` task before calling `POST /api/inventory/reservations/{bookingId}/confirm` outside DB transactions (`seat-inventory-service` transitions `RESERVED -> CONFIRMED` and `show_seats` `LOCKED -> BOOKED` and cleans Redis locks). TX2 then atomically finalizes `CONFIRMING_PAYMENT -> CONFIRMED` + `BookingConfirmedEvent`, protecting against concurrent cancel/expiry races and DB outages/DLT drops. If `PaymentSuccessEvent` arrives after a booking is already terminal, `booking-service` records a durable `PAYMENT_RECONCILE` task rather than silently ignoring it.
   - *(Phase 6)* `notification-service` generates ticket confirmation details + code and emails the user via SMTP.

---

## 5. Five-Minute Redis Seat Reservation Mechanism

To prevent race conditions where two users simultaneously select the same seat, `seat-inventory-service` combines **Redis atomic locking** with **PostgreSQL persistent state**:

- **Key Structure**: `screenly:seat-lock:{showId}:{seatNumber}` → value: `{bookingId}`, TTL: `300` seconds (5 minutes default), using a short `15`s pre-commit grace TTL extended to full `ttlSeconds` after PostgreSQL commit via owner-checked `extend_seat_locks_ttl.lua` so hard pre-commit crashes expire rapidly without racing live requests.
- **Atomic Multi-Seat Acquisition & Owner-Safe Release (Lua Scripts)**:
  - `acquire_seat_locks.lua`: Atomically validates every requested seat key in Redis (`NOT EXISTS` or already equals the retrying `bookingId`). If any key belongs to a different owner (or a conflicting `bookingId`), aborts with conflicting keys and **zero partial locks are left behind**; otherwise executes `SET key bookingId EX ttlSeconds` across all seats atomically. If PostgreSQL subsequently rejects/rolls back the DB hold, `seat-inventory-service` immediately runs `release_seat_locks.lua` as compensation.
  - `release_seat_locks.lua`: Deletes each Redis key **only when** `GET(key) == bookingId`, preventing late release or expiration workers from deleting another booking's newer lock.
  - **Stale Key Reconciliation**: PostgreSQL remains the authoritative source of truth. If Redis rejects due to an existing `otherBookingId` whose PostgreSQL reservation is already `RELEASED` or `EXPIRED` (e.g., after a missed cleanup), `seat-inventory-service` reconciles the stale Redis key and retries Lua acquisition boundedly.
- **PostgreSQL Persistence**: Immediately after Lua lock acquisition, `seat-inventory-service` locks sorted `show_seats` rows, verifies `AVAILABLE` / same-booking `LOCKED`, persists `seat_reservations` + `seat_reservation_items`, updates `show_seats` (`status = 'LOCKED'`, `active_reservation_id`, `locked_by_booking_id = bookingId`, `lock_expires_at`), and enqueues `SeatsReservedEvent` in `outbox_events` inside one transaction.
- **Why Not Redis Keyspace Notifications Alone?**
  - Redis pub/sub keyspace events are fire-and-forget and can be lost during service restarts or network blips.
  - Therefore, `SeatReservationExpirationScheduler` + `SeatReservationExpirationExecutor` poll PostgreSQL using `SELECT ... FROM seat_reservations WHERE status = 'RESERVED' AND lock_expires_at <= NOW() FOR UPDATE SKIP LOCKED`, release `show_seats` back to `AVAILABLE`, mark `seat_reservations` `EXPIRED`, emit `SeatsExpiredEvent` via Outbox (`InventoryOutboxRelay`), and clean up transient Redis keys via Lua **outside** the database transaction (remaining durable even during Redis outages).

---

## 6. Saga Workflow & Compensating Transactions

Screenly uses an **Event-Driven Choreography Saga** with deterministic state machines:

### Happy Path
`BookingCreated` → `SeatsReserved` → `PaymentSuccess` → `Seats BOOKED` + `Booking CONFIRMED` → `BookingConfirmed` → `Ticket Email Sent`

### Compensation Scenarios
1. **Seat Conflict**:
   - `SYNC_HTTP`: `409 SEATS_UNAVAILABLE` from `POST /api/inventory/reservations` → `Booking(FAILED)` with zero outbox reservation events.
   - `ASYNC_EVENT`: `SeatReservationRequestedEvent` → `SeatsReservationFailedEvent` → `Booking(FAILED)`.
2. **Payment Failure & Late Auto-Refund**:
   - `PaymentFailedEvent` emitted →
     - `seat-inventory-service` (Compensating Action): resets `show_seats` from `LOCKED` to `AVAILABLE` (matching `bookingId`) and deletes Redis lock keys.
     - `booking-service` (Compensating Action): transitions `AWAITING_PAYMENT` → `CANCELLED` (`PAYMENT_FAILED`).
     - *(Phase 6)* `notification-service`: sends payment failure email.
   - Late Payment Success after Booking Cancel/Expiry: `payment-service` keeps `PaymentStatus.SUCCEEDED`, schedules/executes durable `Refund` (`PaymentRefundScheduler`) with exponential backoff + lease fencing, and emits `PaymentRefundedEvent` (`screenly.payment.refunded`) rather than leaving unrefunded charges.
3. **5-Minute Timeout Expiration & Stale-Lock Recovery**:
   - `booking-service` `BookingExpirationScheduler` claims overdue `PENDING_SEAT_LOCK`/`AWAITING_PAYMENT` rows via `FOR UPDATE SKIP LOCKED`, persists `EXPIRED` + `expiredAt` + `BookingExpiredEvent` + `SEAT_RELEASE` recovery task (`booking_recovery_tasks`), and invokes `POST /api/inventory/reservations/{bookingId}/release` outside transactions with exponential backoff retries (`BookingRecoveryScheduler`).
   - `BookingStaleLockScheduler` + `BookingReconciliationExecutor` discover aged `PENDING_SEAT_LOCK` bookings via `FOR UPDATE SKIP LOCKED`, inspect outbox and `processed_events` evidence (`booking_id` + `event_type`), query `GET /api/inventory/reservations/{bookingId}` outside DB locks using lease-owned `locked_until` fencing, preserve expected `ASYNC_EVENT` waits (`WAIT_ASYNC`) until expiry, promote lost `RESERVED` replies, and reopen missing `SEAT_RELEASE` compensation for late `SeatsReservedEvent` deliveries.
4. **User-Initiated Cancellation (Pre-Confirmation)**:
   - `booking-service` transitions `PENDING_SEAT_LOCK` or `AWAITING_PAYMENT` → `CANCELLED`, atomically records `BookingCancelledEvent` and `SEAT_RELEASE` task, and releases Inventory seats outside transactions (including in-flight/late reservation races, while refusing cancellation/release of `CONFIRMED` bookings).

---

## 7. Transactional Outbox, Idempotency & Error Handling

### Transactional Outbox Implementation
1. Publishing services own an `outbox_events` table in their own PostgreSQL database.
2. Within a single `@Transactional` service method, the domain entity change (e.g., `INSERT INTO bookings`) and the serialized `EventEnvelope` (`INSERT INTO outbox_events` with `status = 'PENDING'`) commit atomically.
3. `event-catalog-service` (`CatalogOutboxRelay`) polls `LIMIT 50` every `2000ms` (`maxRetries = 5`).
4. `booking-service` (`BookingOutboxRelay`) separates DB locks from Kafka I/O across short transactions:
   - **TX1**: Fails/requeues expired `PROCESSING` leases (`locked_until < now`), claims up to `25` `PENDING` rows via `FOR UPDATE SKIP LOCKED`, and commits `PROCESSING` with `lease-duration-ms = 90000`.
   - **Outside TX**: Sends each claimed event via `KafkaTemplate.send(topic, aggregateId, payload)` with `send-timeout-ms = 3000`.
   - **TX2**: Conditionally marks `PUBLISHED`, requeues `PENDING`, or marks `FAILED` (`max-retries = 5`, metric `screenly.booking.outbox.failed`).
5. Ordering per aggregate is preserved by using `aggregateId` (e.g., `bookingId` or `showId`) as the Kafka partition key.

### Idempotent Consumers, Retries & Dead Letter Topics
- **Idempotency**: `BookingSagaConsumer` atomically records `eventId` via PostgreSQL `INSERT INTO processed_events (event_id, event_type, booking_id, processed_at) ... ON CONFLICT (event_id) DO NOTHING` inside the same `@Transactional` boundary as its domain update. Duplicate deliveries are skipped without triggering DLT routing.
- **Retries & DLT**: `booking-service` `KafkaConsumerConfig` uses Spring Kafka `DefaultErrorHandler` with `ExponentialBackOff` (`1000ms` initial, `2.0x` multiplier, `4000ms` max interval, `7000ms` max elapsed) and `DeadLetterPublishingRecoverer` sending permanently failing records to `<topic>.DLT` (falling back to partition `-1` when partition counts differ). Non-retryable `JsonProcessingException` and `IllegalArgumentException` skip retries and route straight to `.DLT`.

---

## 8. Authentication & Authorization Flow

1. **Registration (`POST /api/auth/register`)**: `user-service` validates input, hashes password with `BCryptPasswordEncoder`, assigns default role `USER`, and persists to `screenly_users`.
2. **Login (`POST /api/auth/login`)**: `user-service` verifies BCrypt hash and signs a **JWT** (HMAC-SHA256 via `jjwt`) containing claims: `sub` (email), `userId` (UUID), `role` (`USER` or `ADMIN`), `iat`, `exp`.
3. **Gateway Verification & Internal Identity Trust Boundary**:
   - Protected requests carry `Authorization: Bearer <token>`.
   - `api-gateway` validates raw request paths before classification (rejecting dot segments, encoded traversal/separators, backslashes, double slashes, and matrix parameters with HTTP `400`), strips any untrusted client-supplied `X-User-Id`, `X-User-Email`, `X-User-Role`, and `X-Internal-Auth` headers on all incoming requests.
   - `api-gateway` validates/sanitizes `X-Correlation-Id` (`^[A-Za-z0-9_-]{1,128}$`), validates the JWT signature and expiration, validates UUID/`role`/`email`, and blocks external requests to non-public `/api/inventory/**` routes (`403 FORBIDDEN`).
   - Before forwarding to downstream services, `api-gateway` injects verified `X-User-Id`, `X-User-Email`, `X-User-Role`, and signs a short-lived HMAC-SHA256 `X-Internal-Auth` assertion binding `(userId, normalizedRole, email, issuedAtEpochSec, httpMethod, requestPath)` using `SCREENLY_INTERNAL_AUTH_SECRET`.
4. **Downstream Enforcement**:
   - `booking-service` (`GatewayHeaderAuthFilter`) verifies `X-Internal-Auth` (constant-time HMAC verification, `60s` max age & `15s` clock-skew bounds, method/path binding, UUID/`role`/`email` validation, and equality with forwarded `X-User-*` headers) before populating `SecurityContext`. Direct requests without a valid Gateway-signed assertion are rejected with HTTP `401`.
   - `payment-service` (`GatewayHeaderAuthFilter`) enforces signed Gateway `X-Internal-Auth` on `/api/payments/**` user/admin endpoints and signed `X-Internal-Service-Auth` (`ROLE_INTERNAL_SERVICE`) on `/api/payments/internal/**` and `/api/payments/callbacks/**` (paired with `X-Provider-Signature` / `X-Provider-Timestamp` HMAC-SHA256 verification), rejecting missing/spoofed headers with HTTP `401`/`403`. Private-network isolation and/or mTLS remain required between internal services within the short replay window.
   - `user-service` (`8081`) and `event-catalog-service` (`8082`) currently enforce RBAC from JWT / Gateway headers and rely on private network isolation behind `api-gateway` (enforcing `X-Internal-Auth` there too is a recommended Phase 4+ hardening step).
   - Services enforce method-level RBAC with `@PreAuthorize("hasRole('ADMIN')")` on `/api/admin/**` endpoints and ownership checks (`booking.userId == currentUserId` or `ADMIN`) on booking resources.
