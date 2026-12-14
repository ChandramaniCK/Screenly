# Development Log — Screenly

Chronological record of architectural decisions, implementations, and verifications.

---

## 2026-12-12 — Complete Architecture & Multi-Module Skeleton

- **Architecture Finalized**:
  - Multi-module Maven backend (`backend/pom.xml`) with `screenly-common` plus 7 independent Spring Boot microservices (`api-gateway`, `user-service`, `event-catalog-service`, `booking-service`, `seat-inventory-service`, `payment-service`, `notification-service`).
  - Database-per-Service isolation in PostgreSQL 16 (`screenly_users`, `screenly_catalog`, `screenly_bookings`, `screenly_inventory`, `screenly_payments`, `screenly_notifications`) with Flyway migrations.
  - Event-driven Booking Saga using Transactional Outbox (`outbox_events`), Idempotent Consumers (`processed_events`), exponential backoff + Dead Letter Topics (`.DLT`), and dual-layer 5-minute seat locks (Redis atomic Lua script + PostgreSQL `FOR UPDATE SKIP LOCKED` expiration sweeper).
  - Gateway-centered JWT authentication and identity header propagation (`X-User-Id`, `X-User-Email`, `X-User-Role`, `X-Correlation-Id`).
- **Artifacts Updated/Created**:
  - Detailed architecture, database design, and Kafka event flow docs (`ARCHITECTURE.md`, `DATABASE_DESIGN.md`, `KAFKA_EVENTS.md`, `PROJECT_PROGRESS.md`, `DEVELOPMENT_LOG.md`, `README.md`).
  - Complete layered folder structure created for all 7 backend microservices and `frontend/` (no business logic implemented yet).

---

## 2026-12-12 — Phase 1: User Service & API Gateway

- **Implemented `user-service` (`8081`)**:
  - Flyway migration `V1__create_users_table.sql` for `screenly_users.users`.
  - `User` entity, `UserRole` (`USER`, `ADMIN`), `UserRepository`, `UserMapper`, `GlobalExceptionHandler`.
  - `JwtServiceImpl` (HMAC-SHA256 via `jjwt`), `AuthServiceImpl` (BCrypt password hashing, duplicate email `409 Conflict`), `UserServiceImpl` (profile fetch/update & admin directory).
  - Stateless `SecurityConfig` + `GatewayAuthenticationFilter` supporting both Gateway-injected headers and direct Bearer JWTs, plus `AdminDataSeeder` for local dev.
- **Implemented `api-gateway` (`8080`)**:
  - Spring Cloud Gateway routes for all 6 downstream services and global CORS (`localhost:5173`, `localhost:3000`).
  - `CorrelationIdFilter` propagating `X-Correlation-Id`.
  - `JwtAuthenticationFilter` stripping spoofed `X-User-*` headers, validating JWTs on protected routes, enforcing `ADMIN` role on `/api/admin/**`, and forwarding verified `X-User-Id`, `X-User-Email`, `X-User-Role`.

---

## 2026-12-12 — Phase 0 & Phase 1 Recovery Audit and Verification

- **Audit & Hardening Completed**:
  - Added `GatewayExceptionHandler` + `GatewayExceptionHandlerTest` in `api-gateway` so routing/connectivity failures emit standard `ErrorResponse` JSON.
  - Added `HttpMessageNotReadableException` and `MethodArgumentTypeMismatchException` handling in `user-service` `GlobalExceptionHandler`.
  - Added `UserServiceImplTest` (`4` unit tests) and expanded `AuthAndUserControllerTest` (`5` WebMvc tests covering `register`, `login`, validation `400`, `/api/users/me` `GET`/`PUT`, and `/api/users` `ADMIN` RBAC).
- **Test Hang Diagnosis**:
  - Identified that `mvn test` previously stalled inside restricted Windows sandbox mode when Mockito's inline mock maker (`byte-buddy-agent`) attempted JVM self-attach (`VirtualMachine.attach`). Running Maven tests in standard host execution resolves this immediately (`10.587s` total).
- **Verification Results**:
  - `mvn -f backend/pom.xml validate` — `BUILD SUCCESS` (`0.494s`).
  - `mvn -f backend/pom.xml clean compile` — `BUILD SUCCESS` across all 9 modules (`44.291s`).
  - `mvn -f backend/pom.xml test` — `BUILD SUCCESS` (`23/23` independent tests passing: `3` `screenly-common`, `7` `api-gateway`, `13` `user-service`).
  - `docker compose -f infrastructure/docker-compose.yml config -q` — valid (`exit 0`). No containers are currently running (`docker compose ps`), so live PostgreSQL/Flyway/Gateway E2E calls remain deferred until Docker services are started.
- **Partial Phase 2 State Observed**:
  - `event-catalog-service` contains partial Phase 2 code from the interrupted run (`V1__init_catalog_schema.sql`, `application.yml`, entities, repositories, DTOs, mapper, outbox, Redis/Kafka/Security config, and `CatalogServiceImpl`), which compiles cleanly. Controllers, data seeder, `@EnableCaching`/`@EnableScheduling`, and tests remain unimplemented and paused before Phase 2.

---

## 2026-12-12 — Manual Live Infrastructure & Phase 1 Verification

- **Verification Type**: Manual live smoke testing (distinct from automated Maven unit/slice tests). No application code, configurations, dependencies, or database schemas were modified, and Phase 2 remains paused.
- **Infrastructure Verified**:
  - Docker Compose infrastructure started successfully: PostgreSQL, Redis, Apache Kafka, Kafka UI, and Mailpit.
  - PostgreSQL accepted connections and all six service databases were verified present.
  - Redis responded with `PONG`.
- **Services & Flyway Verified**:
  - `user-service` started on port `8081`, applied Flyway migration `V1`, and its health endpoint returned `UP`.
  - `api-gateway` started on port `8080` and its health endpoint returned `UP`.
- **Gateway End-to-End Auth Flow Verified**:
  - User registration through `api-gateway` returned HTTP `201`.
  - User login through `api-gateway` returned HTTP `200`.
  - Authenticated `GET /api/users/me` through `api-gateway` returned HTTP `200`.
  - Requests with a missing JWT returned HTTP `401`.
  - Requests with an invalid JWT returned HTTP `401`.

---

## 2026-12-13 — Phase 2: Event Catalog Service Completed

- **Audit & Recovery Fix**:
  - Removed an accidental console log snippet in `user-service` `UserController.java` that blocked compilation during reactor testing.
- **Completed `event-catalog-service` (`8082`)**:
  - Added missing admin update/delete DTOs (`UpdateCityRequest`, `UpdateVenueRequest`, `UpdateScreenRequest`, `UpdateSeatTemplatesRequest`, `UpdateShowRequest`, `SeatTemplateResponse`) and extended `CatalogMapper` and repositories (`CityRepository`, `VenueRepository`, `ScreenRepository`, `ScreenSeatTemplateRepository`, `ShowRepository`).
  - Extended `CatalogService` / `CatalogServiceImpl` with city update/soft-delete, venue/screen/seat-template updates, paginated & sorted `searchEvents`, flexible show filtering (`city`, `date`, `venueId`, `eventId`), show update with overlap checking, and Redis cache eviction across mutations.
  - Added `PublicCatalogController` (`/api/catalog/**`) and `AdminCatalogController` (`/api/admin/catalog/**`, protected by `hasRole('ADMIN')`), `CatalogDataSeeder` (gated by `screenly.catalog.seed-enabled`), `@EnableCaching` & `@EnableScheduling` on `EventCatalogServiceApplication`, and malformed-input handling in `GlobalExceptionHandler`.
- **Automated Verification**:
  - `mvn -f backend/pom.xml validate` — `BUILD SUCCESS` (`1.492s`, all 9 modules).
  - `mvn -f backend/pom.xml clean test` — `BUILD SUCCESS` (`28.694s`, `42/42` tests passing: `3` `screenly-common`, `7` `api-gateway`, `13` `user-service`, `19` `event-catalog-service`).
  - Live PostgreSQL, Redis, and Kafka runtime verification for `event-catalog-service` has not been executed yet and remains pending manual testing.

---

## 2026-12-14 — Phase 3.1: Booking Service Foundation

- **Implemented `booking-service` Foundation (`8083`)**:
  - Updated `backend/booking-service/pom.xml` with `spring-boot-starter-security` and test-scoped `h2`.
  - Created `application.yml` configured for port `8083`, `screenly_bookings` via externalized `DB_HOST`/`DB_PORT`/`DB_USER`/`DB_PASSWORD`, Kafka bootstrap servers, Flyway, and actuator health/info.
  - Created Flyway migration `V1__init_bookings_schema.sql` defining `bookings` (with `@Version` column, unique `booking_reference`, and indexes for user bookings, status/expiry, and show lookups), `booking_seats` (with FK cascade and unique `(booking_id, seat_number)`), `outbox_events`, and `processed_events`.
  - Implemented `Booking`, `BookingSeat`, `OutboxEvent`, `ProcessedEvent`, `BookingStatus`, `OutboxStatus`, repositories, foundation DTOs (`CreateBookingRequest`, `CancelBookingRequest`, `BookingResponse`, `BookingSeatResponse`), `BookingMapper`, `GatewayHeaderAuthFilter`, `SecurityConfig`, and `GlobalExceptionHandler`.
  - Added `BookingRepositoryFlywayTest` (`4` tests) and `BookingFoundationContextTest` (`3` tests) verifying Flyway DDL + Hibernate validation, unique constraints, `@Version` optimistic locking, repository queries, mapper, Jakarta validation, and gateway-header security.
- **Media Storage Alignment**:
  - Preserved separation from future MinIO object storage; no image upload or third-party poster URL dependencies added to `booking-service`.

---

## 2026-12-14 — Phase 3.2: Booking Workflow Implementation

- **Implemented `booking-service` Workflow (`8083`)**:
  - Added REST endpoints in `BookingController` (`/api/bookings`, `/api/bookings/{bookingId}`, `/api/bookings/reference/{bookingReference}`, `/api/bookings/{bookingId}/cancel`) using Gateway-authenticated identity headers, ownership enforcement (`USER` owner or `ADMIN`), and server-side authoritative price calculation via `BigDecimal`.
  - Added HTTP clients (`CatalogClient`, `SeatInventoryClient`, `RestClientConfig`, `DownstreamServiceException`) with configured connect/read timeouts, `Idempotency-Key`, and `X-Correlation-Id` propagation. Documented the proposed Phase 4 Seat Inventory HTTP contract (`/api/inventory/reservations` and `/api/inventory/reservations/{bookingId}/release`), with `screenly.inventory.reservation-mode` supporting both `SYNC_HTTP` and `ASYNC_EVENT`.
  - Separated short database transactions in `BookingTransactionService` from outbound HTTP calls so database row locks are never held across network requests, enforcing valid transitions across `PENDING_SEAT_LOCK`, `AWAITING_PAYMENT`, `CONFIRMED`, `CANCELLED`, `FAILED`, and `EXPIRED` with `@Version` optimistic concurrency control.
  - Added `BookingOutboxWriter`, `BookingOutboxRelay` (PostgreSQL `FOR UPDATE SKIP LOCKED` claiming, bounded retries up to `5` before marking `FAILED`), `BookingSagaConsumer` (idempotent processing via `ProcessedEvent` for `SeatsReservedEvent`, `SeatsReservationFailedEvent`, `SeatsExpiredEvent`), `KafkaTopicConfig`, `KafkaConsumerConfig` (exponential backoff + `.DLT`), and `BookingExpirationScheduler` (DB-backed expiry checks + best-effort seat release).
- **Testing & Verification**:
  - Added unit, WebMvc security/validation, `RestClient` mock-server, Saga/Outbox, short-transaction, and Testcontainers PostgreSQL 16 + Apache Kafka 3.8.1 integration tests (`22/22` tests in `booking-service`).
  - Verified PostgreSQL `FOR UPDATE SKIP LOCKED` outbox claiming, duplicate Kafka event idempotency, expiration transitions, and poison-pill `.DLT` routing against live containerized PostgreSQL 16 and Kafka.
  - Live runtime integration with `seat-inventory-service` awaits Phase 4.

---

## 2026-12-14 — Phase 3.2.1: Critical Correctness and Concurrency Fixes

- **Audit Fixes Implemented in `booking-service`**:
  - **Flyway `V2__booking_idempotency_and_outbox_lease.sql`**: Added `idempotency_key`, `request_hash`, unique constraint `uk_bookings_user_idempotency (user_id, idempotency_key)`, plus outbox `locked_until`, `last_error`, and `idx_bookings_outbox_claim`.
  - **Mode Separation (`SYNC_HTTP` vs `ASYNC_EVENT`)**: Introduced dedicated `SeatReservationRequestedEvent` on `screenly.booking.seat-reservation-requested` emitted only in `ASYNC_EVENT` mode; `SYNC_HTTP` calls `SeatInventoryClient` directly, never emits reservation triggers prematurely, and leaves zero outbox reservation events on `409`/`400`/`404` failures. `BookingCreatedEvent` (`screenly.booking.created`) is emitted once upon entering `AWAITING_PAYMENT`.
  - **Booking Idempotency & In-Flight Cancel Compensation**: Added `Idempotency-Key` support on `POST /api/bookings` returning `200 OK` on payload-matching replay, `409 IDEMPOTENCY_KEY_REUSED` on payload mismatch, and safe concurrent `DataIntegrityViolationException` recovery without double seat reservation. Added compensating `releaseSeatsBestEffort` + `409 BOOKING_STATE_CONFLICT` when cancellation/expiration completes while a synchronous seat reservation is in flight, plus one-shot retry on `OptimisticLockingFailureException` in `cancelBooking`.
  - **Short-Transaction Lease-Based Outbox Relay**: Refactored `BookingOutboxRelay` into TX1 (lease expiry recovery + `FOR UPDATE SKIP LOCKED` claim into `PROCESSING` with `locked_until`), out-of-transaction Kafka publishing preserving original `eventId` and thread interrupt status, and TX2 (`PUBLISHED`/`PENDING`/`FAILED` updates + `screenly.booking.outbox.failed` Micrometer counter).
  - **Atomic Idempotent Consumer & Bounded Expiry**: Replaced check-then-insert in `BookingSagaConsumer` with PostgreSQL `INSERT ... ON CONFLICT (event_id) DO NOTHING`, added safe DLT partition fallback when partition counts differ, and bounded `BookingExpirationScheduler` queries via `Pageable` (`expiry-batch-size: 50`).
- **Automated Verification**:
  - `mvn -f backend/pom.xml validate`, `mvn -f backend/pom.xml clean test` (`69/69` across backend; `27/27` in `booking-service`, including real PostgreSQL 16 and Apache Kafka 3.8.1 concurrency/idempotency/outbox tests), and `mvn -f backend/pom.xml clean package -DskipTests` passed.

---

## 2026-12-14 — Phase 3.4.1: Booking Lifecycle Recovery Schema & Entity Foundation

- **Database & Entity Foundation (`booking-service`)**:
  - Added non-destructive Flyway migration `V3__booking_lifecycle_recovery.sql` extending `bookings` with `reservation_mode` (`NOT NULL DEFAULT 'SYNC_HTTP'`), `expired_at`, and `idx_bookings_stale_lock`, and creating `booking_recovery_tasks` with FK cascade, unique `(booking_id, task_type)`, non-negative `retry_count` / positive `max_retries` / enum `CHECK` constraints, and `idx_recovery_tasks_poll`.
  - Added `ReservationMode` (`SYNC_HTTP`, `ASYNC_EVENT`), `RecoveryTaskType` (`STALE_LOCK_RECONCILE`, `SEAT_RELEASE`), `RecoveryTaskStatus` (`PENDING`, `PROCESSING`, `SUCCEEDED`, `FAILED`), `BookingRecoveryTask` entity, and `BookingRecoveryTaskRepository` (lookup, bounded due-task selection, PostgreSQL `FOR UPDATE SKIP LOCKED` claim query, and lease-owned conditional updates).
  - Updated `Booking` with `reservationMode` and `expiredAt`, and updated `BookingTransactionService.createPendingBooking` to persist the active `ReservationMode` without modifying reservation coordination or existing behavior.
- **Verification**:
  - Verified H2 (`V3` DDL, constraints, repository queries) and Testcontainers PostgreSQL 16 (`V1 -> V2 -> V3` backfill of `SYNC_HTTP` default on pre-existing rows, concurrent `FOR UPDATE SKIP LOCKED` claiming, and lease-owned conditional updates); full backend reactor passed `71/71` tests (`29/29` in `booking-service`).

---

## 2026-12-14 — Phase 3.4.2: Inventory Lookup Contract & Client Hardening

- **Client & Contract Enhancements (`booking-service`)**:
  - Added `InventoryReservationStatus` (`RESERVED`, `RELEASED`, `EXPIRED`, `CONFIRMED`, `NOT_FOUND`), `SeatReservationLookupResult`, and `SeatReleaseOutcome` (`RELEASED`, `ALREADY_ABSENT`).
  - Added `SeatInventoryClient.getReservationStatus(bookingId, correlationId)` for `GET /api/inventory/reservations/{bookingId}`: validates `bookingId`, `showId`, status, and `RESERVED` `lockExpiresAt`; maps HTTP `404` distinctly to `SeatReservationLookupResult.notFound(bookingId)` (`NOT_FOUND`); maps `5xx`, timeouts, connection failures, and malformed/unknown responses to `DownstreamServiceException` (`503`).
  - Hardened `reserveSeats` and added `releaseSeatsWithOutcome` (preserving `void releaseSeats` compatibility): distinguishes `200`/`204` (`RELEASED`), `404` (`ALREADY_ABSENT`), `409` confirmed/unavailable (`ConflictException`), `400` (`BadRequestException`), and `5xx`/timeouts/connection failures (`DownstreamServiceException`, marking timeouts explicitly as ambiguous remote outcomes without client-side automatic retries).
- **Verification**:
  - Added mocked `RestClient` HTTP boundary tests in `CatalogAndInventoryClientTest` covering all 4 lookup states, `404 -> NOT_FOUND`, unknown/malformed payloads, `409`/`400`/`5xx`, timeouts, connection failures, release outcomes, and `Idempotency-Key` / `X-Correlation-Id` headers.
  - Full reactor verification (`mvn validate`, `mvn clean test` `73/73`, `mvn clean package -DskipTests`) passed.

---

## 2026-12-14 — Phase 3.4.3: Durable Compensation & Expiration Upgrade

- **Durable Seat-Release Compensation & Locking (`booking-service`)**:
  - Updated `BookingTransactionService` (`cancelBooking`, `markReservationFailed` when compensating, `expireIfEligible`, `expireOverdueBatch`, `scheduleCompensatingRelease`) to atomically upsert/reopen a `SEAT_RELEASE` task (`booking_recovery_tasks`, deterministic key `release-<bookingId>`) inside the same DB transaction as booking status/outbox updates, while refusing to create or execute releases for `CONFIRMED` bookings.
  - Added millisecond-truncated timestamp normalization (`ChronoUnit.MILLIS`) and `hibernate.jdbc.time_zone: UTC` across runtime & H2 test configs for deterministic lease-owned conditional updates (`locked_until = :expectedLockedUntil`).
  - Added `SeatReleaseExecutor` and `BookingRecoveryScheduler` (`batch-size: 15`, `lease-duration-ms: 120000`, `poll-interval-ms: 5000`, `initial-backoff-ms: 5000`, `max-backoff-ms: 120000`) executing TX1 (`failExpiredLeasesAtMaxRetries`, `requeueExpiredLeases`, `FOR UPDATE SKIP LOCKED` claim, pre-release `CONFIRMED` check) → outside-TX `releaseSeatsWithOutcome` → TX2 (`SUCCEEDED` for `RELEASED`/`ALREADY_ABSENT`, permanent `FAILED` on `409` confirmed conflict or `400`, exponential backoff retry to `FAILED` at `maxRetries = 6`, plus Micrometer counter `screenly.booking.recovery.failed`).
  - Upgraded `BookingExpirationScheduler` to claim overdue `PENDING_SEAT_LOCK` / `AWAITING_PAYMENT` rows concurrently across instances via PostgreSQL `FOR UPDATE SKIP LOCKED` (`BookingRepository.claimOverdueBookings`), persist `EXPIRED` + `expiredAt` (without extending `expiresAt`) + `BookingExpiredEvent` + `SEAT_RELEASE` atomically, and execute immediate release outside TX via `SeatReleaseExecutor`.
- **Verification**:
  - Full reactor verification (`mvn validate`, `mvn clean test` `75/75` with `33/33` in `booking-service` including H2 & real PostgreSQL 16 + Kafka concurrency/crash-recovery tests, and `mvn clean package -DskipTests`) passed.

---

## 2026-12-14 — Phase 3.4.4: Stale Booking Reconciliation & Recovery Hardening

- **Task-Type Isolation & Flyway V4 (`booking-service`)**:
  - Added Flyway migration `V4__reconciliation_indexes_and_processed_booking.sql` adding nullable `processed_events.booking_id`, `idx_processed_events_booking_id`, `idx_outbox_aggregate_event` on `(aggregate_type, aggregate_id, event_type)`, and task-type-leading `idx_recovery_tasks_type_poll` on `(task_type, status, next_attempt_at, locked_until)`.
  - Filtered `claimDuePendingBatch`, `failExpiredLeasesAtMaxRetries`, and `requeueExpiredLeases` in `BookingRecoveryTaskRepository` by `taskType` so `BookingRecoveryScheduler` processes only `SEAT_RELEASE` and `BookingReconciliationExecutor` processes only `STALE_LOCK_RECONCILE` without cross-type starvation.
  - Updated `ProcessedEvent` and `ProcessedEventRepository.insertIfAbsent` to store `booking_id` while preserving compatibility with legacy `NULL` rows.
- **Late Async Reservation Compensation & Expiry Protection**:
  - Updated `BookingTransactionService.markAwaitingPayment` and `BookingSagaConsumer.onSeatsReserved` so late `SeatsReservedEvent` deliveries arriving for `CANCELLED`, `EXPIRED`, or `FAILED` bookings atomically create/reopen `SEAT_RELEASE` inside the transaction and trigger `SeatReleaseExecutor.executeImmediateRelease` after commit (never releasing `CONFIRMED` bookings).
  - Enforced original booking expiry protection in `markAwaitingPayment`: never extends `booking.expiresAt`, uses `min(booking.expiresAt, lockExpiresAt)`, and expires + releases if `expiresAt` or `lockExpiresAt` already elapsed.
- **Stale Discovery & Reconciliation Executor**:
  - Added `BookingStaleLockScheduler` (`stale-threshold-ms: 20000`, `discovery-batch-size: 25`, `batch-size: 15`, `lease-duration-ms: 120000`, `max-retries: 8`, backoff `5000..60000 ms`) discovering stale `PENDING_SEAT_LOCK` bookings via PostgreSQL `FOR UPDATE SKIP LOCKED` and idempotent upsert.
  - Added `BookingReconciliationExecutor` enforcing strict `TX1 (claim + evidence snapshot) -> Outside-TX Inventory Lookup -> TX2 (lease-owned conditional update FIRST, LeaseLostException rollback on 0 rows, fresh Booking state re-read)` and Micrometer metrics (`screenly.booking.reconciliation.outcome`, `screenly.booking.reconciliation.failed`), respecting `SYNC_HTTP` grace/abandonment and never treating `ASYNC_EVENT` `PUBLISHED`/`FAILED` + `NOT_FOUND` or `PENDING`/`PROCESSING` outbox as premature reservation failure.
- **Verification**:
  - Full reactor verification (`mvn validate`, `mvn clean test` `79/79` with `37/37` in `booking-service` across H2 decision-rule/expiry/lease-loss tests and real Testcontainers PostgreSQL 16 + Kafka starvation, concurrent discovery/`SKIP LOCKED`, lease-rollback, cancel race, and late `SeatsReservedEvent` tests, and `mvn clean package -DskipTests`) passed.

---

## 2026-12-14 — Phase 3.4.5: Reconciliation Correctness Corrections

- **Processed-Event Evidence & Terminal Compensation (`booking-service`)**:
  - Updated `BookingTransactionService.ClaimedReconciliationTask` to carry distinct processed `eventType` values (`SeatsReservedEvent`, `SeatsReservationFailedEvent`, `SeatsExpiredEvent`) loaded via `processed_events.booking_id`, and updated `BookingReconciliationExecutor` to distinguish those reply types during reconciliation decisions (resolving `SeatsReservationFailedEvent + NOT_FOUND` as `FAILED`, `SeatsExpiredEvent + NOT_FOUND` as `EXPIRED`, and `SeatsReservedEvent + NOT_FOUND` as `WAIT_ASYNC` until expiry).
  - Updated `claimDueReconciliationTasks` and `applyReconciliationOutcome` so already-terminal `CANCELLED`, `EXPIRED`, or `FAILED` bookings inspect `processed_events` before completing reconciliation: if `SeatsReservedEvent` was processed and `SEAT_RELEASE` is absent or last attempted before `SeatsReservedEvent.processedAt`, TX1/TX2 atomically creates or reopens `SEAT_RELEASE` (`release-<bookingId>`) without duplicating post-reservation `SUCCEEDED` tasks or releasing `CONFIRMED` bookings, and executes immediate release outside TX.
- **Expected Async Wait (`WAIT_ASYNC`), `COMPLETE_ONLY` Invariant, & Outbox Precision**:
  - Added `ReconciliationAction.WAIT_ASYNC` for expected async wait states (`PENDING`/`PROCESSING` outbox, `PUBLISHED + NOT_FOUND`, `FAILED` ambiguous outbox + `NOT_FOUND`, `SYNC_IN_FLIGHT_GRACE`), keeping `retry_count` un-incremented with bounded wait backoff clamped to `booking.expiresAt` while transient HTTP errors continue bounded `RETRY_BACKOFF` (`maxRetries = 8`).
  - Enforced the `COMPLETE_ONLY` invariant inside `applyReconciliationOutcome`: a `PENDING_SEAT_LOCK` unexpired booking never marks `STALE_LOCK_RECONCILE` `SUCCEEDED` and instead defers as `PENDING` while preserving `LeaseLostException` rollback fencing.
  - Normalized `OutboxEvent` and `BookingOutboxRelay` timestamps to millisecond precision (`ChronoUnit.MILLIS`) and aligned the relay fallback lease default (`90000` ms).
- **Verification**:
  - Full reactor verification (`mvn validate`, `mvn clean test` `83/83` with `41/41` in `booking-service` across H2 and real Testcontainers PostgreSQL 16 + Kafka regression tests, and `mvn clean package -DskipTests`) passed.

---

## 2026-12-14 — Phase 3.5.1: Security, Trust Boundary & Booking Validation

- **Gateway-to-Service HMAC Identity Assertion (`screenly-common`, `api-gateway`, `booking-service`)**:
  - Added `SecurityHeaders.HEADER_INTERNAL_AUTH` (`X-Internal-Auth`) and `InternalIdentityAssertionService` in `screenly-common` using HMAC-SHA256 (`MessageDigest.isEqual` constant-time verification) binding `(userId, normalizedRole, normalizedEmail, issuedAtEpochSec, httpMethod, requestPath)` with configurable secret (`SCREENLY_INTERNAL_AUTH_SECRET`, minimum 32 bytes) and bounded validity/clock-skew checks.
  - Hardened `JwtAuthenticationFilter` in `api-gateway` to strip client-supplied `X-User-Id`, `X-User-Email`, `X-User-Role`, and `X-Internal-Auth` headers on all inbound requests, validate JWT UUID/role/email claims, and inject signed `X-Internal-Auth` assertions on authenticated downstream forwarding.
  - Updated `GatewayHeaderAuthFilter` in `booking-service` to verify `X-Internal-Auth` before populating `SecurityContext`, cross-check forwarded `X-User-*` headers against the signed payload, and reject missing or forged/expired/mismatched assertions with HTTP `401`.
- **Gateway Inventory Route Guard & Correlation Sanitization (`api-gateway`, `screenly-common`, `booking-service`)**:
  - Updated `JwtAuthenticationFilter` in `api-gateway` to block external `GET`/`POST`/`PUT`/`PATCH`/`DELETE` access to `/api/inventory/reservations/**` (all non-public `/api/inventory/**` endpoints outside `GET /api/inventory/shows/**`) with HTTP `403 FORBIDDEN` for unauthenticated, `USER`, and `ADMIN` callers.
  - Added `CorrelationIdUtils` (`^[A-Za-z0-9_-]{1,128}$`) across `api-gateway` (`CorrelationIdFilter`) and `booking-service` (`BookingController`, `GatewayHeaderAuthFilter`, `SecurityConfig`, `GlobalExceptionHandler`) to prevent oversized or CRLF-based header/log injection.
  - Standardized role normalization via `Locale.ROOT` and `trim()` before `ROLE_` prefix stripping across Gateway and Booking Controller.
- **Atomic Active-Booking Quota, Catalog Validation & HTTP Exception Mapping (`booking-service`)**:
  - Added PostgreSQL transaction-scoped advisory lock (`pg_advisory_xact_lock` keyed by per-user UUID) in `BookingTransactionService.createPendingBooking` enforcing `screenly.booking.max-active-per-user` (`SCREENLY_MAX_ACTIVE_BOOKINGS_PER_USER`, default `3`) across `PENDING_SEAT_LOCK` and `AWAITING_PAYMENT`, returning HTTP `429 ACTIVE_BOOKING_LIMIT_EXCEEDED` via `TooManyRequestsException` while preserving concurrent and sequential `Idempotency-Key` replays and automatic quota release on `CANCELLED`/`EXPIRED`/`FAILED`/`CONFIRMED`.
  - Added strict structural and arithmetic validation of `CatalogShowDto` and `CatalogSeatTemplateDto` responses (`id`/`eventId`/`screenId` matching, schedule bounds `endTime > startTime`, `priceMultiplier` `(0, 10.00]`, non-blank bounded metadata, non-negative `defaultPrice`/computed seat price), throwing `503 DownstreamServiceException` on invalid Catalog data.
  - Expanded `BookingController` validation (`page >= 0`, `1 <= size <= 50`, `bookingReference` length/pattern) and `GlobalExceptionHandler` mappings (`HandlerMethodValidationException`, `ConstraintViolationException`, `MissingServletRequestParameterException`, `MissingRequestHeaderException`, `HttpRequestMethodNotSupportedException` `405`, `NoResourceFoundException` `404`, `DataIntegrityViolationException` `409 DATA_CONFLICT`).
- **Verification**:
  - Updated `.env.example` with safe `SCREENLY_INTERNAL_AUTH_SECRET`, `SCREENLY_INTERNAL_AUTH_MAX_AGE_SECONDS`, and `SCREENLY_MAX_ACTIVE_BOOKINGS_PER_USER` placeholders, and updated `API_DOCUMENTATION.md`, `ARCHITECTURE.md`, `SETUP_GUIDE.md`, and `PROJECT_PROGRESS.md`.
  - Full backend verification passed: `mvn -f backend/pom.xml validate`, `mvn -f backend/pom.xml clean test` (`90/90`: `4` `screenly-common`, `8` `api-gateway`, `13` `user-service`, `19` `event-catalog-service`, `46` `booking-service` including `BookingSecurityTrustBoundaryContextTest` and real Testcontainers PostgreSQL 16 concurrency quota/idempotency tests), and `mvn -f backend/pom.xml clean package -DskipTests`.

---

## 2026-12-14 — Phase 3.6: Multi-Service End-to-End Booking Integration Testing

- **E2E Test Infrastructure (`booking-service`, `api-gateway`, `user-service`, `event-catalog-service` POMs)**:
  - Configured `maven-dependency-plugin:build-classpath` (`runtime` scope -> `target/runtime-classpath.txt` during `test-compile`) in `api-gateway`, `user-service`, and `event-catalog-service` so E2E tests launch real isolated sibling microservice JVMs cleanly without modifying production code or packaged fat JARs.
  - Added `ServiceProcessRunner` (Java `@argfile` launcher with dynamic port discovery and `/actuator/health` readiness), `E2ETestEnvironment` (shared Testcontainers PostgreSQL 16 with per-service DBs `screenly_users`, `screenly_catalog`, `screenly_bookings`; Redis 7; Apache Kafka 3.8.1; live `UserService`, `EventCatalogService`, and `ApiGateway`), and `ControlledInventoryTestDouble` (`com.sun.net.httpserver.HttpServer` double representing ONLY unimplemented Phase 4 `seat-inventory-service` endpoints).
- **Verified E2E Scenarios (`BookingE2ESyncIntegrationTest` & `BookingE2EAsyncIntegrationTest`, `8` tests)**:
  - **Real Service-to-Service HTTP & Auth Flow**: Admin login and customer registration through `api-gateway -> user-service`, ADMIN catalog setup (`city`, `venue`, `screen`, `event`, `show`) through `api-gateway -> event-catalog-service`, public catalog queries backed by Redis cache and `ShowCreatedEvent` outbox emission to Kafka, and live `booking-service -> event-catalog-service` HTTP show & seat pricing lookups.
  - **Gateway Security, Ownership & Quota**: Rejection of spoofed direct `X-User-*`/`X-Internal-Auth` calls (`401`), stripped unauthenticated Gateway identity headers (`401`), `USER` blocking on `/api/admin/**` (`403`), `/api/inventory/reservations/**` blocking (`403`) & path traversal rejection (`400`) while preserving public `GET /api/inventory/shows/**` (`200`), non-owner `403` vs owner/`ADMIN` `200`, `400` validation failures, `Idempotency-Key` `200` replay & `409 IDEMPOTENCY_KEY_REUSED` mismatch, and PostgreSQL active-booking quota (`429 ACTIVE_BOOKING_LIMIT_EXCEEDED` + release on cancellation).
  - **Lifecycle, Saga, Recovery & Compensation**: Verified `SYNC_HTTP` reservation creation (`201 AWAITING_PAYMENT`), `BookingCreatedEvent` Kafka outbox delivery without duplicate reservation requests, `409 SEATS_UNAVAILABLE` failure without outbox leakage, ambiguous timeout `503` recovery via durable `SEAT_RELEASE` tasks, transient `503` release retries on cancellation (`BookingCancelledEvent`), overdue `EXPIRED` handling (`BookingExpiredEvent` + late `SeatsReservedEvent` non-resurrection), plus `ASYNC_EVENT` `PENDING_SEAT_LOCK -> SeatsReservedEvent -> AWAITING_PAYMENT`, `SeatsReservationFailedEvent`, late reservation release after cancellation, and stale-lock `WAIT_ASYNC` / `RESERVED` reconciliation.
- **Automated Verification**:
  - `mvn -f backend/pom.xml clean test` — `BUILD SUCCESS` (`107/107` tests passing across all 9 modules: `4` `screenly-common`, `12` `api-gateway`, `13` `user-service`, `19` `event-catalog-service`, `59` `booking-service`, `0` failures, `0` errors, `0` skipped).
  - `mvn -f backend/pom.xml clean package -DskipTests` — verified alongside Phase 3.6 completion.
  - Live `seat-inventory-service` (Phase 4) and `payment-service` / `notification-service` (Phases 5–6) integrations remain deferred and were represented only by controlled HTTP and Kafka test doubles.

---

## 2026-12-14 — Phase 3.7: Documentation & Release Readiness

- **Documentation Alignment & Release Readiness Audit**:
  - Updated `README.md`, `docs/ARCHITECTURE.md`, `docs/API_DOCUMENTATION.md`, `docs/DATABASE_DESIGN.md`, `docs/KAFKA_EVENTS.md`, `docs/SETUP_GUIDE.md`, and `docs/PROJECT_PROGRESS.md` to reflect the verified Phases 0–3.6 codebase (`SYNC_HTTP` vs `ASYNC_EVENT` booking flows, `SeatReservationRequestedEvent`, `booking_recovery_tasks` and Flyway `V1`–`V4`, short-TX lease outbox parameters, `GET /api/bookings` sorting parameters, Gateway raw-path canonicalization and `X-Internal-Auth` scope, Windows CMD startup order, and clear separation of implemented services from Phase 4–7 deferred modules).
  - Verified `.env` remains Git-ignored and untracked, `.env.example` holds placeholder values only, zero hardcoded credentials/private keys/tokens exist in tracked or untracked source/docs, and production configs fail closed when `DB_PASSWORD`, `SCREENLY_JWT_SECRET`, `SCREENLY_INTERNAL_AUTH_SECRET`, or `SCREENLY_ADMIN_PASSWORD` are missing/invalid.
  - Executed release verification across all 9 modules (`mvn -f backend/pom.xml clean test`, `mvn -f backend/pom.xml clean package -DskipTests`, `git diff --check`, and `docker compose config -q`).
