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

Then run backend validation/tests or launch individual services from the same CMD session:

```cmd
mvn -f backend/pom.xml validate
mvn -f backend/pom.xml clean test
```

```cmd
mvn -f backend/pom.xml -pl user-service spring-boot:run
mvn -f backend/pom.xml -pl event-catalog-service spring-boot:run
mvn -f backend/pom.xml -pl api-gateway spring-boot:run
```

## Step 4: Import into IntelliJ IDEA Community Edition

1. Open IntelliJ IDEA -> **Open** -> select `backend/pom.xml` -> **Open as Project**.
2. Ensure Project SDK is set to **Java 21** (`File -> Project Structure -> Project -> SDK`).
3. Enable **Annotation Processing** for Lombok (`Settings -> Build, Execution, Deployment -> Compiler -> Annotation Processors -> Enable annotation processing`).
4. In Spring Boot Run Configurations, provide the environment variables from `.env` (or configure an EnvFile plugin pointing to the root `.env`).
