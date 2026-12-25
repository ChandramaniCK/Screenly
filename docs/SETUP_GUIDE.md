# Windows Setup Guide — Screenly

Step-by-step setup instructions for running **Screenly** locally on Windows with IntelliJ IDEA Community Edition.

## Prerequisites

- **JDK 21** (Eclipse Temurin or Oracle JDK 21) — verify `java -version`
- **Maven 3.9+** — verify `mvn -version`
- **Node.js 20+ & npm** — verify `node -v`
- **Docker Desktop for Windows** (with WSL 2 backend enabled) — verify `docker -v`
- **IntelliJ IDEA Community Edition**

## Step 1: Configure Local Environment Variables

Spring Boot processes launched via Maven do **not** automatically read `.env` files, and Docker Compose variable interpolation reads from `--env-file` or the shell environment.

1. Copy `.env.example` to `.env` at the repository root (if `.env` does not already exist):
   ```cmd
   copy .env.example .env
   ```
2. Open the root `.env` file (which is Git-ignored) and fill in your local values for the required secrets:
   - `DB_PASSWORD` — PostgreSQL password for user `DB_USER` (default `screenly`)
   - `SCREENLY_JWT_SECRET` — HMAC-SHA256 signing secret (minimum 32 characters, shared by `user-service` and `api-gateway`)
   - `SCREENLY_INTERNAL_AUTH_SECRET` — HMAC-SHA256 internal user identity assertion secret (minimum 32 characters, shared by `api-gateway`, `booking-service`, and `seat-inventory-service` so downstream services reject forged or direct requests lacking a Gateway signature)
   - `SCREENLY_INTERNAL_SERVICE_SECRET` — Distinct HMAC-SHA256 service-to-service assertion secret (minimum 32 bytes, shared by `booking-service` and `seat-inventory-service` so internal reservation APIs and background schedulers authenticate without fabricating end-user identities)
   - `SCREENLY_ADMIN_PASSWORD` — Password used by `user-service` to seed the initial `ADMIN` account when `SCREENLY_ADMIN_SEED_ENABLED=true`
   - `SCREENLY_ADMIN_EMAIL` — Admin account email (default `admin@screenly.dev`)

Never commit `.env` or place real passwords, tokens, or secrets in tracked files.

## Step 2: Start Infrastructure Containers

From the repository root (`c:\Users\manic\Desktop\Screenly`), pass `--env-file .env` so Docker Compose loads `DB_PASSWORD` and `DB_USER` from the root `.env` file:

```cmd
docker compose --env-file .env -f infrastructure/docker-compose.yml up -d
```

Verify containers are healthy:

```cmd
docker compose -f infrastructure/docker-compose.yml ps
```

### Local Observability Dashboards
- **Kafka UI**: http://localhost:8090
- **Mailpit Email UI**: http://localhost:8025
- **PostgreSQL**: `localhost:5432` (user configured via `DB_USER`, password configured via `DB_PASSWORD`)
- **Redis**: `localhost:6379`

## Step 3: Load `.env` in Windows CMD & Run Services

Before launching any Spring Boot service with Maven in **Windows Command Prompt (`cmd.exe`)**, load `.env` into the current CMD session:

```cmd
for /f "usebackq tokens=1,* delims==" %A in (".env") do @if not "%A"=="" if not "%A:~0,1%"=="#" if not "%B"=="" set "%A=%B"
```

> Note: If you place that loop inside a `.bat` or `.cmd` batch file, double the percent signs (`%%A` and `%%B`).

Then run backend validation, tests, packaging, or launch individual services in startup order from CMD sessions with `.env` loaded:

```cmd
mvn -f backend/pom.xml validate
mvn -f backend/pom.xml clean test
mvn -f backend/pom.xml clean package -DskipTests
```

Recommended local service startup order (after infrastructure containers report healthy):

1. `user-service` (`8081`) — core identity & JWT issuance:
   ```cmd
   mvn -f backend/pom.xml -pl user-service spring-boot:run
   ```
2. `event-catalog-service` (`8082`) — catalog data, Redis cache & `ShowCreatedEvent` outbox:
   ```cmd
   mvn -f backend/pom.xml -pl event-catalog-service spring-boot:run
   ```
3. `seat-inventory-service` (`8084`) — show inventory materialization, Redis Lua seat locks, internal reservation APIs & expiration sweeper:
   ```cmd
   mvn -f backend/pom.xml -pl seat-inventory-service spring-boot:run
   ```
4. `booking-service` (`8083`) — bookings, outbox, Kafka Saga consumers & recovery schedulers:
   ```cmd
   mvn -f backend/pom.xml -pl booking-service spring-boot:run
   ```
5. `payment-service` (`8085`) — payment expectations, simulated gateway, callback verification, reconciliation & auto-refund schedulers:
   ```cmd
   mvn -f backend/pom.xml -pl payment-service spring-boot:run
   ```
6. `api-gateway` (`8080`) — external entry point (start after downstream services are up):
   ```cmd
   mvn -f backend/pom.xml -pl api-gateway spring-boot:run
   ```

> `notification-service` (`8086`) and `frontend/` remain planned for Phases 6–7 and are not runnable yet.

### Optional Service & Integration Test Overrides
- `booking-service` reads `CATALOG_SERVICE_HOST` (`localhost`), `CATALOG_SERVICE_PORT` (`8082`), `INVENTORY_SERVICE_HOST` (`localhost`), `INVENTORY_SERVICE_PORT` (`8084`), `INVENTORY_RESERVATION_MODE` (`SYNC_HTTP` or `ASYNC_EVENT`), `SCREENLY_MAX_ACTIVE_BOOKINGS_PER_USER` (`3`), `SCREENLY_INTERNAL_AUTH_MAX_AGE_SECONDS` (`60`), `SCREENLY_INTERNAL_SERVICE_MAX_AGE_SECONDS` (`60`), and `SCREENLY_SCHEDULING_ENABLED` (`true`).
- Outside the `test` profile, services fail closed if required secrets are missing or too short:
  - `DB_PASSWORD` is required by `docker-compose.yml` (`:?`) and all persistent services.
  - `SCREENLY_JWT_SECRET` (minimum 32 bytes for HS256) is required by `user-service` and `api-gateway`.
  - `SCREENLY_INTERNAL_AUTH_SECRET` (minimum 32 bytes) is required by `api-gateway`, `booking-service`, `seat-inventory-service`, and `payment-service`.
  - `SCREENLY_INTERNAL_SERVICE_SECRET` (minimum 32 bytes) is required by `booking-service`, `seat-inventory-service`, and `payment-service`. Production deployments must pair internal HMAC assertions with private-network isolation and/or mTLS between internal services because assertions remain valid for their short replay window (`60s` + `15s` clock skew).
  - `SCREENLY_PAYMENT_CALLBACK_ENABLED` defaults to `true`; when enabled, `SCREENLY_PAYMENT_CALLBACK_SECRET` (minimum 32 bytes) is validated at startup and `payment-service` fails fast if missing or too short. `SCREENLY_PAYMENT_CALLBACK_MAX_AGE_SECONDS` defaults to `300`, `SCREENLY_PAYMENT_CALLBACK_ALLOW_LEGACY_V1` defaults to `true` (rejecting `.` delimiters in legacy IDs; `v2` uses Base64url encoding), `SCREENLY_PAYMENT_STALE_PROCESSING_MS` defaults to `45000`, and `SCREENLY_PAYMENT_SIMULATED_TEST_DIRECTIVES` defaults safely to `false` (enable only in local dev/test).
  - `SCREENLY_ADMIN_PASSWORD` is referenced directly in `user-service/src/main/resources/application.yml` (`${SCREENLY_ADMIN_PASSWORD}`), so it must be set in the environment even when `SCREENLY_ADMIN_SEED_ENABLED=false`.
- Running `booking-service`, `seat-inventory-service`, or `payment-service` E2E tests in isolation (`-pl <service> test`) requires compiled sibling modules and `target/runtime-classpath.txt` files first (`mvn -f backend/pom.xml test-compile` or `mvn -f backend/pom.xml clean test`).
- Testcontainers integration tests in `booking-service` include `src/test/resources/docker-java.properties` (`api.version=1.44`) for Docker Desktop Engine 29+ compatibility; Docker Desktop must be running when executing `mvn -f backend/pom.xml clean test`.

## Step 4: Import into IntelliJ IDEA Community Edition

1. Open IntelliJ IDEA -> **Open** -> select `backend/pom.xml` -> **Open as Project**.
2. Ensure Project SDK is set to **Java 21** (`File -> Project Structure -> Project -> SDK`).
3. Enable **Annotation Processing** for Lombok (`Settings -> Build, Execution, Deployment -> Compiler -> Annotation Processors -> Enable annotation processing`).
4. In Spring Boot Run Configurations, provide the environment variables from `.env` (or configure an EnvFile plugin pointing to the root `.env`).
