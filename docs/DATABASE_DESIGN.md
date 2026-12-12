# Database Design — Screenly

Screenly strictly follows **Database-per-Service** isolation in PostgreSQL 16. Each microservice owns its own logical database, managed via Flyway migrations (`src/main/resources/db/migration`). Cross-database joins and foreign keys are forbidden.

---

## 1. Ownership Matrix

| Service | PostgreSQL Database | Owned Tables |
| :--- | :--- | :--- |
| `user-service` | `screenly_users` | `users` |
| `event-catalog-service` | `screenly_catalog` | `cities`, `venues`, `screens`, `screen_seat_templates`, `events`, `shows`, `outbox_events` |
| `seat-inventory-service` | `screenly_inventory` | `show_seats`, `outbox_events`, `processed_events` |
| `booking-service` | `screenly_bookings` | `bookings`, `booking_seats`, `outbox_events`, `processed_events` |
| `payment-service` | `screenly_payments` | `payments`, `payment_expectations`, `outbox_events`, `processed_events` |
| `notification-service` | `screenly_notifications` | `notifications`, `processed_events` |

---

## 2. Detailed Table Definitions

### A. `screenly_users` (`user-service`)
- **`users`**
  - `id` (`UUID` PK)
  - `full_name` (`VARCHAR(120)` NOT NULL)
  - `email` (`VARCHAR(160)` UNIQUE NOT NULL)
  - `password_hash` (`VARCHAR(255)` NOT NULL)
  - `phone` (`VARCHAR(20)`)
  - `role` (`VARCHAR(20)` NOT NULL — `USER`, `ADMIN`)
  - `preferred_city` (`VARCHAR(80)`)
  - `active` (`BOOLEAN` NOT NULL DEFAULT true)
  - `created_at` (`TIMESTAMPTZ` NOT NULL)
  - `updated_at` (`TIMESTAMPTZ` NOT NULL)

### B. `screenly_catalog` (`event-catalog-service`)
- **`cities`**: `id` (`UUID` PK), `name` (`VARCHAR(80)` UNIQUE), `state` (`VARCHAR(80)`), `active` (`BOOLEAN`).
- **`venues`**: `id` (`UUID` PK), `city_id` (`UUID` FK → `cities.id`), `name` (`VARCHAR(150)`), `address` (`TEXT`), `created_at` (`TIMESTAMPTZ`).
- **`screens`**: `id` (`UUID` PK), `venue_id` (`UUID` FK → `venues.id`), `name` (`VARCHAR(80)`), `total_seats` (`INT`).
- **`screen_seat_templates`**: `id` (`UUID` PK), `screen_id` (`UUID` FK → `screens.id`), `seat_number` (`VARCHAR(16)`), `row_label` (`VARCHAR(8)`), `column_number` (`INT`), `seat_tier` (`VARCHAR(30)` — `REGULAR`, `PREMIUM`, `VIP`), `default_price` (`NUMERIC(10,2)`).
- **`events`**: `id` (`UUID` PK), `title` (`VARCHAR(200)`), `category` (`VARCHAR(40)` — `MOVIE`, `COMEDY`, `CONCERT`, `THEATRE`, `LIVE_EVENT`), `description` (`TEXT`), `language` (`VARCHAR(50)`), `duration_minutes` (`INT`), `age_rating` (`VARCHAR(20)`), `poster_url` (`TEXT`), `base_price` (`NUMERIC(10,2)`), `status` (`VARCHAR(20)` — `ACTIVE`, `ARCHIVED`), `created_at`, `updated_at`.
- **`shows`**: `id` (`UUID` PK), `event_id` (`UUID` FK → `events.id`), `screen_id` (`UUID` FK → `screens.id`), `show_date` (`DATE`), `start_time` (`TIMESTAMPTZ`), `end_time` (`TIMESTAMPTZ`), `price_multiplier` (`NUMERIC(5,2)` DEFAULT `1.00`), `status` (`VARCHAR(20)` — `SCHEDULED`, `CANCELLED`).
- **`outbox_events`**: Standard Transactional Outbox table.

### C. `screenly_inventory` (`seat-inventory-service`)
- **`show_seats`**
  - `id` (`UUID` PK)
  - `show_id` (`UUID` NOT NULL)
  - `seat_number` (`VARCHAR(16)` NOT NULL)
  - `row_label` (`VARCHAR(8)` NOT NULL)
  - `column_number` (`INT` NOT NULL)
  - `seat_tier` (`VARCHAR(30)` NOT NULL)
  - `price` (`NUMERIC(10,2)` NOT NULL)
  - `status` (`VARCHAR(20)` NOT NULL — `AVAILABLE`, `LOCKED`, `BOOKED`)
  - `locked_by_booking_id` (`UUID`)
  - `lock_expires_at` (`TIMESTAMPTZ`)
  - `version` (`BIGINT` NOT NULL DEFAULT 0 — optimistic locking safeguard)
  - **Constraints/Indexes**: `UNIQUE (show_id, seat_number)`, index on `(status, lock_expires_at)` for fast expiration sweeper queries.
- **`outbox_events`**, **`processed_events`**.

### D. `screenly_bookings` (`booking-service`)
- **`bookings`**
  - `id` (`UUID` PK)
  - `booking_reference` (`VARCHAR(32)` UNIQUE NOT NULL)
  - `user_id` (`UUID` NOT NULL)
  - `user_email` (`VARCHAR(160)` NOT NULL)
  - `show_id` (`UUID` NOT NULL)
  - `event_title` (`VARCHAR(200)` NOT NULL)
  - `venue_name` (`VARCHAR(150)` NOT NULL)
  - `show_start_time` (`TIMESTAMPTZ` NOT NULL)
  - `total_amount` (`NUMERIC(10,2)` NOT NULL)
  - `currency` (`VARCHAR(10)` NOT NULL DEFAULT `'INR'`)
  - `status` (`VARCHAR(30)` NOT NULL — `PENDING_SEAT_LOCK`, `AWAITING_PAYMENT`, `CONFIRMED`, `CANCELLED`, `FAILED`, `EXPIRED`)
  - `failure_reason` (`VARCHAR(255)`)
  - `expires_at` (`TIMESTAMPTZ` NOT NULL)
  - `created_at` (`TIMESTAMPTZ` NOT NULL)
  - `updated_at` (`TIMESTAMPTZ` NOT NULL)
- **`booking_seats`**
  - `id` (`UUID` PK)
  - `booking_id` (`UUID` FK → `bookings.id`)
  - `seat_number` (`VARCHAR(16)` NOT NULL)
  - `seat_tier` (`VARCHAR(30)` NOT NULL)
  - `price` (`NUMERIC(10,2)` NOT NULL)
- **`outbox_events`**, **`processed_events`**.

### E. `screenly_payments` (`payment-service`)
- **`payment_expectations`** (local Saga projection built from `SeatsReservedEvent`)
  - `booking_id` (`UUID` PK)
  - `booking_reference` (`VARCHAR(32)` NOT NULL)
  - `user_id` (`UUID` NOT NULL)
  - `user_email` (`VARCHAR(160)` NOT NULL)
  - `expected_amount` (`NUMERIC(10,2)` NOT NULL)
  - `currency` (`VARCHAR(10)` NOT NULL)
  - `expires_at` (`TIMESTAMPTZ` NOT NULL)
  - `status` (`VARCHAR(20)` NOT NULL — `OPEN`, `PAID`, `EXPIRED`, `CANCELLED`)
- **`payments`**
  - `id` (`UUID` PK)
  - `booking_id` (`UUID` UNIQUE NOT NULL)
  - `idempotency_key` (`VARCHAR(128)` UNIQUE NOT NULL)
  - `user_id` (`UUID` NOT NULL)
  - `amount` (`NUMERIC(10,2)` NOT NULL)
  - `currency` (`VARCHAR(10)` NOT NULL)
  - `payment_method` (`VARCHAR(40)` NOT NULL)
  - `status` (`VARCHAR(20)` NOT NULL — `SUCCESS`, `FAILED`)
  - `transaction_reference` (`VARCHAR(64)` UNIQUE)
  - `failure_reason` (`VARCHAR(255)`)
  - `created_at` (`TIMESTAMPTZ` NOT NULL)
- **`outbox_events`**, **`processed_events`**.

### F. `screenly_notifications` (`notification-service`)
- **`notifications`**
  - `id` (`UUID` PK)
  - `booking_id` (`UUID` NOT NULL)
  - `user_id` (`UUID` NOT NULL)
  - `recipient_email` (`VARCHAR(160)` NOT NULL)
  - `notification_type` (`VARCHAR(40)` NOT NULL — `BOOKING_CONFIRMED`, `PAYMENT_FAILED`, `BOOKING_EXPIRED`)
  - `ticket_code` (`VARCHAR(64)`)
  - `subject` (`VARCHAR(255)` NOT NULL)
  - `body` (`TEXT` NOT NULL)
  - `delivery_status` (`VARCHAR(20)` NOT NULL — `SENT`, `FAILED`)
  - `error_message` (`TEXT`)
  - `created_at` (`TIMESTAMPTZ` NOT NULL)
  - `sent_at` (`TIMESTAMPTZ`)
- **`processed_events`**.

---

## 3. Shared Reliability Tables (Used Across Services)

- **`outbox_events`**: `id` (`UUID` PK), `aggregate_type`, `aggregate_id`, `event_type`, `topic`, `payload` (`TEXT`), `status` (`PENDING`/`PUBLISHED`/`FAILED`), `retry_count`, `created_at`, `published_at`.
- **`processed_events`**: `event_id` (`UUID` PK), `event_type`, `processed_at`.
