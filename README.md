# Screenly — Event & Movie Ticket Booking Platform

**Screenly** is a production-style, event-driven microservices platform inspired by BookMyShow for booking tickets across **Movies, Comedy Shows, Concerts, Theatre Performances, and Live Events**.

---

## Tech Stack

- **Backend**: Java 21, Spring Boot 3.4.x, Spring Cloud Gateway 2024.0.x, Maven Multi-Module
- **Frontend**: React 18, TypeScript, Vite, Tailwind CSS
- **Persistence**: PostgreSQL 16 (Database-per-Service isolation + Flyway migrations)
- **Messaging**: Apache Kafka (KRaft mode) with Transactional Outbox, Idempotent Consumers, Retries & Dead Letter Topics (DLTs)
- **Caching & Locking**: Redis 7 (5-minute atomic Lua seat locks + catalog read caching)
- **Email (Dev)**: Mailpit SMTP server
- **Containerization**: Docker & Docker Compose

---

## Repository Structure

```text
Screenly/
├── README.md
├── docs/
│   ├── ARCHITECTURE.md
│   ├── DATABASE_DESIGN.md
│   ├── API_DOCUMENTATION.md
│   ├── KAFKA_EVENTS.md
│   ├── PROJECT_PROGRESS.md
│   ├── DEVELOPMENT_LOG.md
│   └── SETUP_GUIDE.md
├── infrastructure/
│   ├── docker-compose.yml
│   └── postgres/init-databases.sql
├── backend/
│   ├── pom.xml
│   ├── screenly-common/
│   ├── api-gateway/
│   ├── user-service/
│   ├── event-catalog-service/
│   ├── booking-service/
│   ├── seat-inventory-service/
│   ├── payment-service/
│   └── notification-service/
└── frontend/
    └── src/
        ├── api/
        ├── components/
        ├── context/
        ├── pages/
        ├── types/
        └── utils/
```

---

## Services Overview & Implementation Status

| Service | Port | Responsibility | Owned Database | Status |
| :--- | :--- | :--- | :--- | :--- |
| `api-gateway` | `8080` | Edge routing, CORS, JWT validation, raw-path canonicalization, external `/api/inventory/**` (except `GET /api/inventory/shows/**`), `/api/payments/internal/**` & `/api/payments/callbacks/**` restriction (`403`), correlation ID propagation, `X-Internal-Auth` signing | — | Implemented (Phases 1, 3.5.1, 4.2.2, 5) |
| `user-service` | `8081` | Registration, login, BCrypt hashing, JWT issuance, RBAC (`USER`, `ADMIN`), profiles | `screenly_users` (`V1`) | Implemented (Phase 1) |
| `event-catalog-service` | `8082` | Movies/events, cities, venues, screens, seat templates, shows, search/filtering, Redis cache, `ShowCreatedEvent` outbox | `screenly_catalog` (`V1`) | Implemented (Phase 2) |
| `booking-service` | `8083` | Booking creation/retrieval/cancel, `Idempotency-Key`, advisory-lock user quota, `SYNC_HTTP`/`ASYNC_EVENT` reservation modes, Saga consumers, lease-based outbox relay, expiry & payment-confirmation/reconciliation/refund recovery | `screenly_bookings` (`V1`–`V6`) | Implemented (Phases 3–5 remediation) |
| `seat-inventory-service` | `8084` | Show materialization, public seat availability, 5-min Redis Lua locks, internal reservation/confirm/release APIs, DB expiry sweeper & outbox | `screenly_inventory` (`V1`) | Implemented (Phase 4) |
| `payment-service` | `8085` | Idempotent payment initiation, simulated gateway + `v2` signed provider callbacks, late-success refund protection, lease-fenced reconciliation/outbox, `verifyRefund` final-attempt recovery & payment events | `screenly_payments` (`V1`) | Implemented (Phase 5 + audit remediation) |
| `notification-service` | `8086` | Ticket generation, confirmation & payment-failure emails via SMTP | `screenly_notifications` | Skeleton (Phase 6 pending) |

`frontend/` currently contains skeleton folders only (Phase 7 pending). Future media/poster object storage (MinIO) remains deferred outside `booking-service`.

---

## Quick Start (Infrastructure & Build)

1. Copy `.env.example` to `.env` at the repository root and set required local secrets (`DB_PASSWORD`, `SCREENLY_JWT_SECRET`, `SCREENLY_INTERNAL_AUTH_SECRET`, `SCREENLY_INTERNAL_SERVICE_SECRET`, `SCREENLY_PAYMENT_CALLBACK_SECRET`, `SCREENLY_ADMIN_PASSWORD`):
   ```cmd
   copy .env.example .env
   ```
2. Start backing infrastructure containers (PostgreSQL, Redis, Kafka, Kafka UI, Mailpit):
   ```cmd
   docker compose --env-file .env -f infrastructure/docker-compose.yml up -d
   ```
3. In Windows Command Prompt (`cmd.exe`), load `.env` into your current session before running Maven builds or Spring Boot services:
   ```cmd
   for /f "usebackq tokens=1,* delims==" %A in (".env") do @if not "%A"=="" if not "%A:~0,1%"=="#" if not "%B"=="" set "%A=%B"
   ```
4. Validate, run the full test suite (Docker Desktop required for Testcontainers PostgreSQL/Redis/Kafka suites), and build JAR packages:
   ```cmd
   mvn -f backend/pom.xml validate
   mvn -f backend/pom.xml clean test
   mvn -f backend/pom.xml clean package -DskipTests
   ```
5. Start implemented services locally in order (separate CMD terminals with `.env` loaded):
   ```cmd
   mvn -f backend/pom.xml -pl user-service spring-boot:run
   mvn -f backend/pom.xml -pl event-catalog-service spring-boot:run
   mvn -f backend/pom.xml -pl seat-inventory-service spring-boot:run
   mvn -f backend/pom.xml -pl booking-service spring-boot:run
   mvn -f backend/pom.xml -pl payment-service spring-boot:run
   mvn -f backend/pom.xml -pl api-gateway spring-boot:run
   ```

See [Windows Setup Guide](docs/SETUP_GUIDE.md) for detailed environment variables and IntelliJ IDEA setup.

---

## Documentation Index

- [System Architecture](docs/ARCHITECTURE.md)
- [Database Design](docs/DATABASE_DESIGN.md)
- [Kafka Events & Saga Flows](docs/KAFKA_EVENTS.md)
- [API Documentation](docs/API_DOCUMENTATION.md)
- [Project Progress](docs/PROJECT_PROGRESS.md)
- [Development Log](docs/DEVELOPMENT_LOG.md)
- [Windows Setup Guide](docs/SETUP_GUIDE.md)
