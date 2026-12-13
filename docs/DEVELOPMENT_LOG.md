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
