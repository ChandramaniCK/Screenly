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
| **API Gateway** (`api-gateway`) | `8080` | Single external entry point. Handles CORS, request routing, JWT signature validation, RBAC pre-checks, correlation ID injection (`X-Correlation-Id`), and identity header propagation (`X-User-Id`, `X-User-Email`, `X-User-Role`). |
| **User Service** (`user-service`) | `8081` | User registration, login, BCrypt password hashing, JWT issuance, profile retrieval/update, and role management (`USER`, `ADMIN`). |
| **Event Catalog Service** (`event-catalog-service`) | `8082` | CRUD for movies, comedy shows, concerts, theatre performances, and live events; manages cities, venues, screens/halls, seat layout templates, and show timings; search & filter by city, category, and date; Redis read caching; emits `ShowCreatedEvent`. |
| **Booking Service** (`booking-service`) | `8083` | Booking creation, unique booking reference generation (`SCR-YYYYMMDD-XXXX`), Saga state tracking (`PENDING_SEAT_LOCK` → `AWAITING_PAYMENT` → `CONFIRMED` / `CANCELLED` / `FAILED` / `EXPIRED`), user booking history, and fallback booking timeout sweeper. |
| **Seat Inventory Service** (`seat-inventory-service`) | `8084` | Maintains per-show seat availability (`AVAILABLE`, `LOCKED`, `BOOKED`), enforces 5-minute atomic Redis Lua seat locks, prevents double-booking, runs scheduled DB lock expiration sweeper, confirms seats on payment, and releases seats on failure/expiry. |
| **Payment Service** (`payment-service`) | `8085` | Processes simulated payments, enforces duplicate-payment prevention via `Idempotency-Key` and unique `booking_id`, caches valid booking payment expectations from `SeatsReservedEvent`, tracks payment status, and emits `PaymentSuccessEvent` / `PaymentFailedEvent`. |
| **Notification Service** (`notification-service`) | `8086` | Generates ticket confirmation payloads/codes and sends booking confirmation and payment failure emails asynchronously via SMTP (Mailpit in dev), decoupled from booking transactions. |

---

## 3. Inter-Service Communication (REST vs Kafka)

### Synchronous REST (External Client → Gateway → Services)
- Used strictly for user-initiated queries and commands requiring immediate HTTP feedback:
  - Auth & profile operations (`user-service`)
  - Browsing/searching cities, events, shows, and admin catalog management (`event-catalog-service`)
  - Querying live seat availability map (`seat-inventory-service`)
  - Initiating a booking (`POST /api/bookings`), polling/fetching booking details (`GET /api/bookings/{id}`), cancelling a booking (`booking-service`)
  - Submitting a payment (`POST /api/payments`) and checking payment status (`payment-service`)
  - Viewing user notification/ticket records (`notification-service`)
- **Rule**: Services do **not** chain synchronous REST calls during the booking/payment transaction path. Where catalog metadata is needed for booking display, `booking-service` stores the snapshot or fetches read-only catalog metadata with timeouts/circuit-breakers outside the Saga commit path.

### Asynchronous Kafka Events (Service ↔ Service)
- Used for all cross-service state propagation and Saga orchestration:
  - Catalog → Inventory (`ShowCreatedEvent`)
  - Booking ↔ Inventory (`BookingCreatedEvent`, `SeatsReservedEvent`, `SeatsReservationFailedEvent`, `SeatsExpiredEvent`, `BookingCancelledEvent`)
  - Payment → Inventory & Booking & Notification (`PaymentSuccessEvent`, `PaymentFailedEvent`)
  - Booking → Notification (`BookingConfirmedEvent`, `BookingCancelledEvent`, `BookingExpiredEvent`)

---

## 4. Booking Lifecycle (Seat Selection to Ticket Confirmation)

1. **Browse & Select Show**: User chooses city, event (movie/concert/comedy/theatre/live event), date, and showtime via `event-catalog-service`.
2. **View Seat Map**: Frontend calls `GET /api/inventory/shows/{showId}/seats` to inspect `AVAILABLE`, `LOCKED`, and `BOOKED` seats.
3. **Create Booking**: User selects seats and clicks *Proceed to Pay* → `POST /api/bookings`. `booking-service` creates `Booking` (`PENDING_SEAT_LOCK`, `expiresAt = now + 5m`) + `BookingCreatedEvent` in `outbox_events` and returns `201 Created`.
4. **Acquire 5-Min Seat Lock**: `seat-inventory-service` consumes `BookingCreatedEvent`, runs an atomic Redis Lua script (`SET NX EX 300`) across all requested seats, updates `show_seats` to `LOCKED`, and emits `SeatsReservedEvent`.
5. **Payment Window Opens**: `booking-service` updates status to `AWAITING_PAYMENT`; `payment-service` records a `payment_expectations` row. Frontend shows the 5-minute countdown timer and payment screen.
6. **Payment Execution**: User submits payment (`POST /api/payments` with `Idempotency-Key`). `payment-service` executes simulated payment and emits `PaymentSuccessEvent` (or `PaymentFailedEvent`).
7. **Confirmation & Ticket Delivery**:
   - `seat-inventory-service` transitions seats `LOCKED` → `BOOKED` and deletes transient Redis locks.
   - `booking-service` transitions booking `AWAITING_PAYMENT` → `CONFIRMED` and emits `BookingConfirmedEvent`.
   - `notification-service` generates ticket confirmation details + code and emails the user via SMTP.

---

## 5. Five-Minute Redis Seat Reservation Mechanism

To prevent race conditions where two users simultaneously select the same seat, `seat-inventory-service` combines **Redis atomic locking** with **PostgreSQL persistent state**:

- **Key Structure**: `screenly:seat-lock:{showId}:{seatNumber}` → value: `{bookingId}`, TTL: `300` seconds (5 minutes).
- **Atomic Multi-Seat Acquisition (Lua Script)**:
  - All requested seats for a booking are checked in one atomic Redis Lua script (`EVAL`).
  - Phase 1 of script: Check `EXISTS` for every seat key. If **any** seat key already exists (with a different `bookingId`), abort immediately and return the conflicting seat numbers — **zero partial locks are left behind**.
  - Phase 2 of script: Execute `SET key bookingId EX 300` for every seat atomically.
- **PostgreSQL Persistence**: Immediately after Lua lock acquisition, `seat-inventory-service` updates `show_seats` in PostgreSQL (`status = 'LOCKED'`, `locked_by_booking_id = bookingId`, `lock_expires_at = now + 5m`) inside a transaction.
- **Why Not Redis Keyspace Notifications Alone?**
  - Redis pub/sub keyspace events are fire-and-forget and can be lost during service restarts or network blips.
  - Therefore, a `@Scheduled` expiration sweeper runs every 10 seconds in `seat-inventory-service` using `SELECT ... FROM show_seats WHERE status = 'LOCKED' AND lock_expires_at < NOW() FOR UPDATE SKIP LOCKED`, transitions expired rows back to `AVAILABLE`, and emits `SeatsExpiredEvent` via Outbox.

---

## 6. Saga Workflow & Compensating Transactions

Screenly uses an **Event-Driven Choreography Saga** with deterministic state machines:

### Happy Path
`BookingCreated` → `SeatsReserved` → `PaymentSuccess` → `Seats BOOKED` + `Booking CONFIRMED` → `BookingConfirmed` → `Ticket Email Sent`

### Compensation Scenarios
1. **Seat Conflict**:
   - `BookingCreated` → Redis/DB detects seat already `LOCKED`/`BOOKED` → emits `SeatsReservationFailedEvent` → `booking-service` transitions `PENDING_SEAT_LOCK` → `FAILED`.
2. **Payment Failure**:
   - `PaymentFailedEvent` emitted →
     - `seat-inventory-service` (Compensating Action): resets `show_seats` from `LOCKED` to `AVAILABLE` (matching `bookingId`) and deletes Redis lock keys.
     - `booking-service` (Compensating Action): transitions `AWAITING_PAYMENT` → `CANCELLED` (`PAYMENT_FAILED`).
     - `notification-service`: sends payment failure email.
3. **5-Minute Timeout Expiration**:
   - `seat-inventory-service` expiration sweeper releases expired `LOCKED` rows → `AVAILABLE` and emits `SeatsExpiredEvent`.
   - `booking-service` transitions `AWAITING_PAYMENT` → `EXPIRED` and emits `BookingExpiredEvent`.
4. **User-Initiated Cancellation (Pre-Confirmation)**:
   - `booking-service` transitions `AWAITING_PAYMENT` → `CANCELLED` and emits `BookingCancelledEvent`.
   - `seat-inventory-service` releases `LOCKED` seats back to `AVAILABLE` and deletes Redis locks.

---

## 7. Transactional Outbox, Idempotency & Error Handling

### Transactional Outbox Implementation
1. Each publishing service owns an `outbox_events` table in its own PostgreSQL database.
2. Within a single `@Transactional` service method, the domain entity change (e.g., `INSERT INTO bookings`) and the serialized `EventEnvelope` (`INSERT INTO outbox_events` with `status = 'PENDING'`) commit atomically.
3. An `@Scheduled` Outbox Relay polls batches (`status = 'PENDING' ORDER BY created_at LIMIT 50 FOR UPDATE SKIP LOCKED`), publishes via `KafkaTemplate.send(topic, aggregateId, payload)`, and updates `status = 'PUBLISHED'` (`published_at = NOW()`).
4. Ordering per aggregate is preserved by using `aggregateId` (e.g., `bookingId` or `showId`) as the Kafka partition key.

### Idempotent Consumers, Retries & Dead Letter Topics
- **Idempotency**: Every consumer checks `processed_events` (`event_id` PK) before processing and inserts `(event_id, event_type, processed_at)` inside the same `@Transactional` boundary as its domain update. Duplicate deliveries are safely skipped.
- **Retries & DLT**: Spring Kafka `DefaultErrorHandler` with `ExponentialBackOff` (3 retries: 1s → 3s → 9s) and `DeadLetterPublishingRecoverer` sends permanently failing records to `<topic>.DLT` without blocking healthy partitions. Non-retryable deserialization/validation errors skip retries and route straight to `.DLT`.

---

## 8. Authentication & Authorization Flow

1. **Registration (`POST /api/auth/register`)**: `user-service` validates input, hashes password with `BCryptPasswordEncoder`, assigns default role `USER`, and persists to `screenly_users`.
2. **Login (`POST /api/auth/login`)**: `user-service` verifies BCrypt hash and signs a **JWT** (HMAC-SHA256 via `jjwt`) containing claims: `sub` (email), `userId` (UUID), `role` (`USER` or `ADMIN`), `iat`, `exp`.
3. **Gateway Verification**:
   - Protected requests carry `Authorization: Bearer <token>`.
   - `api-gateway` strips any untrusted client-supplied `X-User-*` headers, validates the JWT signature and expiration, and injects verified `X-User-Id`, `X-User-Email`, `X-User-Role`, and `X-Correlation-Id` headers when forwarding to downstream services.
4. **Downstream Enforcement**:
   - Downstream services reconstruct `SecurityContext` from verified headers (or validate JWT directly for defense-in-depth) and enforce method-level RBAC with `@PreAuthorize("hasRole('ADMIN')")` on `/api/admin/**` endpoints and ownership checks (`booking.userId == currentUserId`) on user resources.
