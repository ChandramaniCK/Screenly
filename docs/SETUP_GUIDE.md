# Windows Setup Guide — Screenly

Step-by-step setup instructions for running **Screenly** locally on Windows with IntelliJ IDEA Community Edition.

## Prerequisites

- **JDK 21** (Eclipse Temurin or Oracle JDK 21) — verify `java -version`
- **Maven 3.9+** — verify `mvn -version`
- **Node.js 20+ & npm** — verify `node -v`
- **Docker Desktop for Windows** (with WSL 2 backend enabled) — verify `docker -v`
- **IntelliJ IDEA Community Edition**

## Step 1: Start Infrastructure Containers

From the repository root (`c:\Users\manic\Desktop\Screenly`):

```powershell
docker compose -f infrastructure/docker-compose.yml up -d
```

Verify containers are healthy:

```powershell
docker compose -f infrastructure/docker-compose.yml ps
```

### Local Observability Dashboards
- **Kafka UI**: http://localhost:8090
- **Mailpit Email UI**: http://localhost:8025
- **PostgreSQL**: `localhost:5432` (user: `screenly`, password: `screenly_dev_password`)
- **Redis**: `localhost:6379`

## Step 2: Build & Test Backend Modules

```powershell
cd backend
mvn clean test
```

## Step 3: Import into IntelliJ IDEA Community Edition

1. Open IntelliJ IDEA -> **Open** -> select `backend/pom.xml` -> **Open as Project**.
2. Ensure Project SDK is set to **Java 21** (`File -> Project Structure -> Project -> SDK`).
3. Enable **Annotation Processing** for Lombok (`Settings -> Build, Execution, Deployment -> Compiler -> Annotation Processors -> Enable annotation processing`).
