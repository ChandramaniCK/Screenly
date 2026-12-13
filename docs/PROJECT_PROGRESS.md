# Project Progress — Screenly

Tracks implementation progress across all phases. Updated at the completion of each phase.

## Phase Checklist

| Phase | Scope | Status | Verification & Dependencies |
| :--- | :--- | :--- | :--- |
| **Phase 0** | Foundation: repo baseline, docs, Docker infra (`Postgres`, `Kafka`, `Redis`, `Mailpit`), Parent POM & `screenly-common`, full backend/frontend folder skeletons | Completed | Automated: `mvn validate`, `mvn clean compile`, `mvn test` (`3/3` in `screenly-common`), `docker compose config -q` (`exit 0`). Manual live (2026-12-12): Docker infra (`Postgres`, `Redis`, `Kafka`, `Kafka UI`, `Mailpit`) started; PostgreSQL accepted connections with all 6 DBs present; Redis returned `PONG`. |
| **Phase 1** | User Service (`user-service`: Auth, JWT, BCrypt, RBAC, profile, error handling) and API Gateway (`api-gateway`: Routing, CORS, JWT filter, correlation ID, error handler) | Completed | Automated: `mvn test` (`7/7` in `api-gateway`, `13/13` in `user-service`). Manual live (2026-12-12): `user-service` (`8081`, Flyway `V1` applied, health `UP`) & `api-gateway` (`8080`, health `UP`); Gateway register (`201`), login (`200`), `/api/users/me` (`200`), missing JWT (`401`), invalid JWT (`401`). |
| **Phase 2** | Event Catalog Service (`event-catalog-service`: Cities, Venues, Screens, Seat Templates, Events, Shows, Redis cache, Outbox `ShowCreatedEvent`, Seeder) | Completed | Automated: `mvn validate`, `mvn clean test` (`19/19` in `event-catalog-service`, `42/42` across backend). Live Postgres/Redis/Kafka verification pending manual run. |
| **Phase 3** | Booking Service (`booking-service`: Booking API, Outbox `BookingCreatedEvent`, Saga state transitions, fallback timeout sweeper) | Pending | Depends on `event-catalog-service` (show/pricing lookup) and `seat-inventory-service` (live Saga seat reservation events). |
| **Phase 4** | Seat Inventory Service (`seat-inventory-service`: 5-min Redis Lua locks, DB seat state, expiration sweeper, DLT) | Pending | Consumes `ShowCreatedEvent` from `event-catalog-service` and Saga events from `booking-service` / `payment-service`; enables live E2E booking reservation flow. |
| **Phase 5** | Payment Service (`payment-service`: Idempotent simulated payments, `SeatsReservedEvent` projection, compensation triggers) | Pending | Depends on `SeatsReservedEvent`; emits `PaymentSuccessEvent` / `PaymentFailedEvent` consumed by `booking-service` and `seat-inventory-service`. |
| **Phase 6** | Notification Service (`notification-service`: Ticket generation, Mailpit SMTP emails) | Pending | Consumes `BookingConfirmedEvent`, `PaymentFailedEvent`, and `BookingExpiredEvent`. |
| **Phase 7** | Frontend (`React + TypeScript + Vite + Tailwind CSS`) | Pending | Integrates with all backend APIs via `api-gateway`. |
| **Phase 8** | Full Dockerization (`docker-compose.apps.yml`) & E2E audit | Pending | Containerized E2E smoke test across all services and infrastructure. |
