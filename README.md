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

## Services Overview

| Service | Port | Responsibility | Owned Database |
| :--- | :--- | :--- | :--- |
| `api-gateway` | `8080` | Edge routing, CORS, JWT validation, correlation ID propagation | — |
| `user-service` | `8081` | Registration, login, BCrypt hashing, JWT issuance, RBAC (`USER`, `ADMIN`), profiles | `screenly_users` |
| `event-catalog-service` | `8082` | Movies/events, cities, venues, screens, shows, search/filtering, Redis cache | `screenly_catalog` |
| `booking-service` | `8083` | Booking creation, Saga tracking, timeout sweeper, history | `screenly_bookings` |
| `seat-inventory-service` | `8084` | Seat availability, 5-min Redis Lua locks, DB seat state, expiration sweeper | `screenly_inventory` |
| `payment-service` | `8085` | Idempotent simulated payments, status tracking, success/failure events | `screenly_payments` |
| `notification-service` | `8086` | Ticket generation, confirmation & payment-failure emails via SMTP | `screenly_notifications` |

---

## Quick Start (Infrastructure & Build)

1. Start local backing infrastructure (PostgreSQL, Kafka, Kafka UI, Redis, Mailpit):
   ```powershell
   docker compose -f infrastructure/docker-compose.yml up -d
   ```
2. Validate, compile, and run unit/slice tests across backend modules:
   ```powershell
   mvn -f backend/pom.xml validate
   mvn -f backend/pom.xml clean compile
   mvn -f backend/pom.xml test
   ```
3. Run Phase 1 services locally (after infrastructure containers are up):
   ```powershell
   mvn -f backend/pom.xml -pl user-service spring-boot:run
   mvn -f backend/pom.xml -pl api-gateway spring-boot:run
   ```

---

## Documentation Index

- [System Architecture](docs/ARCHITECTURE.md)
- [Database Design](docs/DATABASE_DESIGN.md)
- [Kafka Events & Saga Flows](docs/KAFKA_EVENTS.md)
- [API Documentation](docs/API_DOCUMENTATION.md)
- [Project Progress](docs/PROJECT_PROGRESS.md)
- [Development Log](docs/DEVELOPMENT_LOG.md)
- [Windows Setup Guide](docs/SETUP_GUIDE.md)
