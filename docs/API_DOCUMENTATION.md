# API Documentation — Screenly

All external client traffic enters through **API Gateway (`http://localhost:8080`)**.

---

## Standard Response Envelopes

### Success (`ApiResponse<T>`)
```json
{
  "success": true,
  "message": "Operation successful",
  "data": {},
  "timestamp": "2026-12-12T00:00:00Z",
  "traceId": "c1f8b92e-..."
}
```

### Error (`ErrorResponse`)
```json
{
  "status": 400,
  "errorCode": "VALIDATION_FAILED",
  "message": "Request validation failed",
  "path": "/api/auth/register",
  "timestamp": "2026-12-12T00:00:00Z",
  "traceId": "c1f8b92e-...",
  "validationErrors": {
    "email": "Email must be valid"
  }
}
```

---

## Phase 1: User Service & API Gateway Endpoints

Default seeded development admin (when `screenly.admin.seed-enabled=true`):
- Email: `admin@screenly.dev`
- Password: `Admin@12345`

### Authentication (`/api/auth/**` — Public)

| Method | Path | Request Body | Response (`200`/`201`) |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/auth/register` | `{ fullName, email, password, phone?, preferredCity? }` | `201 Created` — `ApiResponse<AuthResponse>` (`accessToken`, `tokenType`, `expiresInMs`, `user`) |
| `POST` | `/api/auth/login` | `{ email, password }` | `200 OK` — `ApiResponse<AuthResponse>` |

### User Profiles & Directory (`/api/users/**` — Authenticated)

| Method | Path | Role | Request / Query | Response |
| :--- | :--- | :--- | :--- | :--- |
| `GET` | `/api/users/me` | `USER`, `ADMIN` | — | `200 OK` — `ApiResponse<UserProfileResponse>` |
| `PUT` | `/api/users/me` | `USER`, `ADMIN` | `{ fullName, phone?, preferredCity? }` | `200 OK` — `ApiResponse<UserProfileResponse>` |
| `GET` | `/api/users` | `ADMIN` | `?page=0&size=20` | `200 OK` — `ApiResponse<PageResponse<UserProfileResponse>>` |
| `GET` | `/api/users/{id}` | `ADMIN` | Path `UUID` | `200 OK` — `ApiResponse<UserProfileResponse>` |

---

## Upcoming Service Routes

| Service | Base Path | Auth | Planned Phase |
| :--- | :--- | :--- | :--- |
| `event-catalog-service` | `/api/catalog/**`, `/api/admin/catalog/**` | Public (read) / `ADMIN` (write) | Phase 2 |
| `seat-inventory-service` | `/api/inventory/**` | Public (seat map) / Internal | Phase 3 |
| `booking-service` | `/api/bookings/**` | `USER`, `ADMIN` | Phase 4 |
| `payment-service` | `/api/payments/**` | `USER`, `ADMIN` | Phase 5 |
| `notification-service` | `/api/notifications/**` | `USER`, `ADMIN` | Phase 6 |
