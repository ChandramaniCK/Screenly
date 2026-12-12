# Project Progress — Screenly

Tracks implementation progress across all phases. Updated at the completion of each phase.

## Phase Checklist

| Phase | Scope | Status | Verification |
| :--- | :--- | :--- | :--- |
| **Phase 0** | Repo baseline, docs, Docker infra (`Postgres`, `Kafka`, `Redis`, `Mailpit`), Parent POM & `screenly-common`, full backend/frontend folder skeletons | Completed | Automated: `mvn validate`, `mvn clean compile`, `mvn test` (`3/3` in `screenly-common`), `docker compose config -q` (`exit 0`). Manual live (2026-12-12): Docker infra (`Postgres`, `Redis`, `Kafka`, `Kafka UI`, `Mailpit`) started; PostgreSQL accepted connections with all 6 DBs present; Redis returned `PONG`. |
| **Phase 1** | `user-service` (Auth, JWT, BCrypt, RBAC, profile, error handling) & `api-gateway` (Routing, CORS, JWT filter, correlation ID, error handler) | Completed | Automated: `mvn test` (`7/7` in `api-gateway`, `13/13` in `user-service`). Manual live (2026-12-12): `user-service` (`8081`, Flyway `V1` applied, health `UP`) & `api-gateway` (`8080`, health `UP`); Gateway register (`201`), login (`200`), `/api/users/me` (`200`), missing JWT (`401`), invalid JWT (`401`). |
| **Phase 2** | `event-catalog-service` (Events, Venues, Screens, Shows, Redis cache, Outbox `ShowCreatedEvent`) | Partially Started (Paused) | Migration, entities, repos, DTOs, mapper, outbox, security/Redis/Kafka config & `CatalogServiceImpl` compile cleanly; controllers, seeder & tests not started |
| **Phase 3** | `seat-inventory-service` (5-min Redis Lua locks, DB seat state, expiration sweeper, DLT) | Pending | Concurrency & expiration tests |
| **Phase 4** | `booking-service` (Booking API, Outbox `BookingCreatedEvent`, Saga state transitions) | Pending | Saga happy-path & compensation tests |
| **Phase 5** | `payment-service` (Idempotent simulated payments, compensation triggers) | Pending | Duplicate-payment & failure-compensation tests |
| **Phase 6** | `notification-service` (Ticket generation, Mailpit SMTP emails) | Pending | End-to-end backend Saga + Mailpit check |
| **Phase 7** | React + TypeScript + Vite + Tailwind CSS Frontend | Pending | `npm run build` + full UI booking flow |
| **Phase 8** | Full Dockerization (`docker-compose.apps.yml`) & E2E audit | Pending | Containerized E2E smoke test |
