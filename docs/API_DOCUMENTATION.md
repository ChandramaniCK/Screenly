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

Default seeded development admin (when `screenly.admin.seed-enabled=true` and `SCREENLY_ADMIN_PASSWORD` is configured):
- Email configured via `SCREENLY_ADMIN_EMAIL` (default `admin@screenly.dev`)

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

## Phase 2: Event Catalog Service Endpoints

### Public Catalog (`/api/catalog/**` — Public)

| Method | Path | Query / Params | Response |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/catalog/cities` | — | `200 OK` — `ApiResponse<List<CityResponse>>` (cached in Redis) |
| `GET` | `/api/catalog/venues` | `?city=` | `200 OK` — `ApiResponse<List<VenueResponse>>` |
| `GET` | `/api/catalog/venues/{venueId}/screens` | Path `UUID` | `200 OK` — `ApiResponse<List<ScreenResponse>>` |
| `GET` | `/api/catalog/screens/{screenId}/seats` | Path `UUID` | `200 OK` — `ApiResponse<List<SeatTemplateResponse>>` |
| `GET` | `/api/catalog/events` | `?city=&category=&date=YYYY-MM-DD&q=&page=0&size=20&sortBy=createdAt&sortDir=desc` | `200 OK` — `ApiResponse<PageResponse<EventResponse>>` |
| `GET` | `/api/catalog/events/{eventId}` | Path `UUID` | `200 OK` — `ApiResponse<EventResponse>` (cached in Redis) |
| `GET` | `/api/catalog/events/{eventId}/shows` | `?city=&date=YYYY-MM-DD&venueId=` | `200 OK` — `ApiResponse<List<ShowResponse>>` (cached in Redis) |
| `GET` | `/api/catalog/shows` | `?city=&date=YYYY-MM-DD&venueId=&eventId=` | `200 OK` — `ApiResponse<List<ShowResponse>>` |
| `GET` | `/api/catalog/shows/{showId}` | Path `UUID` | `200 OK` — `ApiResponse<ShowResponse>` |

### Admin Catalog (`/api/admin/catalog/**` — `ADMIN` Role Required)

| Method | Path | Request Body | Response |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/admin/catalog/cities` | `{ name, state }` | `201 Created` — `ApiResponse<CityResponse>` |
| `PUT` | `/api/admin/catalog/cities/{cityId}` | `{ name, state, active }` | `200 OK` — `ApiResponse<CityResponse>` |
| `DELETE` | `/api/admin/catalog/cities/{cityId}` | — | `200 OK` — Deactivates if venues exist, deletes otherwise |
| `POST` | `/api/admin/catalog/venues` | `{ cityId, name, address }` | `201 Created` — `ApiResponse<VenueResponse>` |
| `PUT` | `/api/admin/catalog/venues/{venueId}` | `{ cityId, name, address }` | `200 OK` — `ApiResponse<VenueResponse>` |
| `POST` | `/api/admin/catalog/screens` | `{ venueId, name, rows, seatsPerRow, regularPrice, premiumPrice, vipPrice }` | `201 Created` — `ApiResponse<ScreenResponse>` |
| `PUT` | `/api/admin/catalog/screens/{screenId}` | `{ name }` | `200 OK` — `ApiResponse<ScreenResponse>` |
| `PUT` | `/api/admin/catalog/screens/{screenId}/seats` | `{ seats: [{ seatNumber, rowLabel, columnNumber, seatTier, defaultPrice }] }` | `200 OK` — `ApiResponse<List<SeatTemplateResponse>>` |
| `POST` | `/api/admin/catalog/events` | `{ title, category, description, language, durationMinutes, ageRating, posterUrl?, basePrice }` | `201 Created` — `ApiResponse<EventResponse>` |
| `PUT` | `/api/admin/catalog/events/{eventId}` | `{ title, category, description, language, durationMinutes, ageRating, posterUrl?, basePrice, status }` | `200 OK` — `ApiResponse<EventResponse>` |
| `DELETE` | `/api/admin/catalog/events/{eventId}` | — | `200 OK` — Archives event (`ARCHIVED`) |
| `POST` | `/api/admin/catalog/shows` | `{ eventId, screenId, startTime, priceMultiplier? }` | `201 Created` — `ApiResponse<ShowResponse>` (+ Outbox `ShowCreatedEvent`) |
| `PUT` | `/api/admin/catalog/shows/{showId}` | `{ startTime, priceMultiplier, status }` | `200 OK` — `ApiResponse<ShowResponse>` |

---

## Upcoming Service Routes

| Service | Base Path | Auth | Planned Phase |
| :--- | :--- | :--- | :--- |
| `seat-inventory-service` | `/api/inventory/**` | Public (seat map) / Internal | Phase 3 |
| `booking-service` | `/api/bookings/**` | `USER`, `ADMIN` | Phase 4 |
| `payment-service` | `/api/payments/**` | `USER`, `ADMIN` | Phase 5 |
| `notification-service` | `/api/notifications/**` | `USER`, `ADMIN` | Phase 6 |
