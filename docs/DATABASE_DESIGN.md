# Database Design — Screenly

Screenly strictly follows **Database-per-Service** isolation in PostgreSQL 16. Each microservice owns its own logical database, managed via Flyway migrations (`src/main/resources/db/migration`). Cross-database joins and foreign keys are forbidden.

---

## 1. Ownership Matrix

| Service | PostgreSQL Database | Owned Tables | Flyway Status |
| :--- | :--- | :--- | :--- |
| `user-service` | `screenly_users` | `users` | `V1` implemented |
| `event-catalog-service` | `screenly_catalog` | `cities`, `venues`, `screens`, `screen_seat_templates`, `events`, `shows`, `outbox_events` | `V1` implemented |
| `booking-service` | `screenly_bookings` | `bookings`, `booking_seats`, `booking_recovery_tasks`, `outbox_events`, `processed_events` | `V1`–`V5` implemented |
| `seat-inventory-service` | `screenly_inventory` | `show_inventories`, `seat_reservations`, `show_seats`, `seat_reservation_items`, `outbox_events`, `processed_events` | `V1` implemented (Phase 4.1) |
| `payment-service` | `screenly_payments` | `payment_expectations`, `payments`, `refunds`, `payment_callbacks`, `outbox_events`, `processed_events` | `V1` implemented (Phase 5) |
| `notification-service` | `screenly_notifications` | `notifications`, `processed_events` | Planned (Phase 6) |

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

### C. `screenly_inventory` (`seat-inventory-service` — Flyway `V1`)
- **`show_inventories`**
  - `show_id` (`UUID` PK), `event_id` (`UUID` NOT NULL), `screen_id` (`UUID` NOT NULL), `show_start_time` (`TIMESTAMPTZ` NOT NULL), `total_seats` (`INT` NOT NULL `> 0`), `status` (`VARCHAR(20)` — `ACTIVE`, `CANCELLED`), `version` (`BIGINT` NOT NULL DEFAULT 0), `created_at`, `updated_at`.
  - **Index**: `idx_show_inventories_status_start` on `(status, show_start_time)`.
- **`seat_reservations`**
  - `id` (`UUID` PK), `booking_id` (`UUID` UNIQUE NOT NULL), `show_id` (`UUID` FK → `show_inventories.show_id` ON DELETE RESTRICT), `idempotency_key` (`VARCHAR(128)` nullable, scoped `UNIQUE (show_id, idempotency_key)` for `SYNC_HTTP` creates while allowing multiple `NULL` `ASYNC_EVENT` requests), `request_hash` (`VARCHAR(64)`), `status` (`VARCHAR(20)` — `RESERVED`, `CONFIRMED`, `RELEASED`, `EXPIRED`), `seat_count` (`INT` NOT NULL `> 0`), `expires_at`, `confirmed_at`, `released_at`, `expired_at`, `release_reason` (`VARCHAR(255)`), `version` (`BIGINT` NOT NULL DEFAULT 0), `created_at`, `updated_at`.
  - **Constraints/Indexes**: `UNIQUE (booking_id)`, `UNIQUE (show_id, idempotency_key)`, `CHECK (idempotency_key IS NULL OR LENGTH(TRIM(idempotency_key)) > 0)`, `idx_seat_reservations_status_expires` on `(status, expires_at)`, `idx_seat_reservations_show_status` on `(show_id, status)`.
- **`show_seats`**
  - `id` (`UUID` PK), `show_id` (`UUID` FK → `show_inventories.show_id` ON DELETE CASCADE), `seat_number` (`VARCHAR(16)` NOT NULL), `row_label` (`VARCHAR(8)` NOT NULL), `column_number` (`INT` NOT NULL `> 0`), `seat_tier` (`VARCHAR(30)` NOT NULL), `price` (`NUMERIC(10,2)` NOT NULL `>= 0`), `status` (`VARCHAR(20)` NOT NULL — `AVAILABLE`, `LOCKED`, `BOOKED`), `active_reservation_id` (`UUID` FK → `seat_reservations.id` ON DELETE RESTRICT), `locked_by_booking_id` (`UUID`), `lock_expires_at` (`TIMESTAMPTZ`), `booked_at` (`TIMESTAMPTZ`), `version` (`BIGINT` NOT NULL DEFAULT 0), `created_at`, `updated_at`.
  - **Constraints/Indexes**: `UNIQUE (show_id, seat_number)` (`uk_show_seat`, aligned with Event Catalog's seat layout uniqueness), hold-state invariant `chk_show_seat_hold_state` (requiring `booked_at IS NOT NULL` when `BOOKED`), indexes `idx_show_seats_show_status (show_id, status)`, `idx_show_seats_status_expires (status, lock_expires_at)`, and `idx_show_seats_active_reservation (active_reservation_id)`.
- **`seat_reservation_items`**
  - `id` (`UUID` PK), `reservation_id` (`UUID` FK → `seat_reservations.id` ON DELETE CASCADE), `show_seat_id` (`UUID` FK → `show_seats.id` ON DELETE RESTRICT), `seat_number` (`VARCHAR(16)` NOT NULL), `created_at` (`TIMESTAMPTZ` NOT NULL).
  - **Constraints/Indexes**: `UNIQUE (reservation_id, show_seat_id)`, `UNIQUE (reservation_id, seat_number)`, indexes on `(reservation_id)` and `(show_seat_id)`.
- **`outbox_events`**, **`processed_events`** (`V1`: includes `locked_until`/`last_error` on outbox and `booking_id`/`show_id` on `processed_events` with `idx_inventory_outbox_claim`, `idx_inventory_outbox_aggregate_event`, `idx_inventory_processed_booking`, `idx_inventory_processed_show`).

### D. `screenly_bookings` (`booking-service`)
- **`bookings`**
  - `id` (`UUID` PK)
  - `booking_reference` (`VARCHAR(32)` UNIQUE NOT NULL)
  - `idempotency_key` (`VARCHAR(128)`) & `request_hash` (`VARCHAR(64)`) — unique per `(user_id, idempotency_key)` via `uk_bookings_user_idempotency` (Flyway `V2`)
  - `user_id` (`UUID` NOT NULL)
  - `user_email` (`VARCHAR(160)` NOT NULL)
  - `show_id` (`UUID` NOT NULL)
  - `event_id` (`UUID` NOT NULL)
  - `event_title` (`VARCHAR(200)` NOT NULL)
  - `venue_name` (`VARCHAR(150)` NOT NULL)
  - `screen_name` (`VARCHAR(80)` NOT NULL)
  - `show_start_time` (`TIMESTAMP WITH TIME ZONE` NOT NULL)
  - `total_amount` (`NUMERIC(10,2)` NOT NULL)
  - `currency` (`VARCHAR(10)` NOT NULL)
  - `status` (`VARCHAR(30)` NOT NULL — `PENDING_SEAT_LOCK`, `AWAITING_PAYMENT`, `CONFIRMING_PAYMENT`, `CONFIRMED`, `CANCELLED`, `FAILED`, `EXPIRED`)
  - `reservation_mode` (`VARCHAR(20)` NOT NULL DEFAULT `'SYNC_HTTP'` — `SYNC_HTTP`, `ASYNC_EVENT`, added in Flyway `V3`)
  - `failure_reason` (`VARCHAR(255)`)
  - `transaction_reference` (`VARCHAR(64)`)
  - `expires_at` (`TIMESTAMP WITH TIME ZONE` NOT NULL)
  - `confirmed_at` (`TIMESTAMP WITH TIME ZONE`)
  - `cancelled_at` (`TIMESTAMP WITH TIME ZONE`)
  - `expired_at` (`TIMESTAMP WITH TIME ZONE`, added in Flyway `V3`)
  - `version` (`BIGINT` NOT NULL DEFAULT 0 — optimistic concurrency control)
  - `created_at` (`TIMESTAMP WITH TIME ZONE` NOT NULL)
  - `updated_at` (`TIMESTAMP WITH TIME ZONE` NOT NULL)
  - **Indexes**: `(user_id, created_at DESC)`, `(status, expires_at)`, `(show_id)`, `(status, created_at)` (`idx_bookings_stale_lock`, Flyway `V3`).
- **`booking_seats`**
  - `id` (`UUID` PK)
  - `booking_id` (`UUID` FK → `bookings.id` ON DELETE CASCADE)
  - `seat_number` (`VARCHAR(16)` NOT NULL)
  - `seat_tier` (`VARCHAR(30)` NOT NULL)
  - `price` (`NUMERIC(10,2)` NOT NULL)
  - **Constraints/Indexes**: `UNIQUE (booking_id, seat_number)`, index on `(booking_id)`.
- **`booking_recovery_tasks`** (Flyway `V3` + `V5`)
  - `id` (`UUID` PK)
  - `booking_id` (`UUID` FK → `bookings.id` ON DELETE CASCADE)
  - `task_type` (`VARCHAR(40)` NOT NULL — `STALE_LOCK_RECONCILE`, `SEAT_RELEASE`, `PAYMENT_CONFIRM`, `PAYMENT_RECONCILE`, updated in Flyway `V5`)
  - `idempotency_key` (`VARCHAR(128)` NOT NULL)
  - `reason` (`VARCHAR(255)`)
  - `status` (`VARCHAR(20)` NOT NULL — `PENDING`, `PROCESSING`, `SUCCEEDED`, `FAILED`)
  - `retry_count` (`INT` NOT NULL DEFAULT 0 — `CHECK (retry_count >= 0)`)
  - `max_retries` (`INT` NOT NULL DEFAULT 6 — `CHECK (max_retries > 0)`)
  - `next_attempt_at` (`TIMESTAMP WITH TIME ZONE` NOT NULL)
  - `locked_until` (`TIMESTAMP WITH TIME ZONE`)
  - `last_attempt_at` (`TIMESTAMP WITH TIME ZONE`)
  - `last_error` (`VARCHAR(500)`)
  - `source_event_id` (`UUID`, added in Flyway `V5`), `source_event_type` (`VARCHAR(128)`, `V5`), `transaction_reference` (`VARCHAR(64)`, `V5`)
  - `created_at` (`TIMESTAMP WITH TIME ZONE` NOT NULL)
  - `updated_at` (`TIMESTAMP WITH TIME ZONE` NOT NULL)
  - **Constraints/Indexes**: `UNIQUE (booking_id, task_type)`, index `idx_recovery_tasks_poll` on `(status, next_attempt_at, locked_until)` (Flyway `V3`), and task-type-leading index `idx_recovery_tasks_type_poll` on `(task_type, status, next_attempt_at, locked_until)` (Flyway `V4`).
- **`outbox_events`**, **`processed_events`** (`BookingOutboxRelay` claims `PENDING` outbox rows with `FOR UPDATE SKIP LOCKED` into leased `PROCESSING` rows via `locked_until` + `last_error`, publishes outside DB transactions, and updates in TX2; Flyway `V4` adds `idx_outbox_aggregate_event` on `(aggregate_type, aggregate_id, event_type)` for reconciliation lookup; `BookingSagaConsumer` deduplicates Kafka events atomically using `INSERT ... ON CONFLICT (event_id) DO NOTHING`, recording nullable `booking_id` indexed by `idx_processed_events_booking_id` from Flyway `V4`).
- **Schema Status**: Flyway `V1__init_bookings_schema.sql`, `V2__booking_idempotency_and_outbox_lease.sql`, `V3__booking_lifecycle_recovery.sql`, `V4__reconciliation_indexes_and_processed_booking.sql`, `V5__payment_confirmation_recovery.sql`, and `V6__payment_refund_recovery.sql` (adding `PAYMENT_REFUND` to `chk_recovery_task_type`); `@Version` optimistic locking and `FOR UPDATE` row locks protect concurrent transitions across REST cancellations, Kafka Saga events, `BookingExpirationScheduler`, `BookingRecoveryScheduler` (`SEAT_RELEASE`, `PAYMENT_CONFIRM`, `PAYMENT_RECONCILE`, `PAYMENT_REFUND`), and `BookingReconciliationExecutor`.

### E. `screenly_payments` (`payment-service`)
- **`payment_expectations`** (authoritative local Saga projection built primarily from `BookingCreatedEvent`, plus out-of-order `BookingCancelledEvent`, `BookingExpiredEvent`, and `SeatsExpiredEvent`)
  - `booking_id` (`UUID` PK)
  - `booking_reference` (`VARCHAR(32)`), `user_id` (`UUID`), `user_email` (`VARCHAR(160)`), `show_id` (`UUID`), `seat_numbers` (`TEXT`), `expected_amount` (`NUMERIC(10,2)` CHECK `IS NULL OR > 0`), `currency` (`VARCHAR(10)`), `expires_at` (`TIMESTAMPTZ`) — all nullable when an out-of-order terminal event creates the row before `BookingCreatedEvent`, and enforced NOT NULL via `chk_payment_expectations_open_fields` whenever `status = 'OPEN'`
  - `status` (`VARCHAR(20)` NOT NULL — `OPEN`, `PAID`, `FAILED`, `CANCELLED`, `EXPIRED`)
  - `terminal_event_type` (`VARCHAR(128)`), `terminal_reason` (`VARCHAR(255)`), `terminal_at` (`TIMESTAMPTZ`), `version` (`BIGINT` `@Version`), `created_at`, `updated_at`
  - **Indexes**: `idx_payment_expectations_user_status (user_id, status)`, `idx_payment_expectations_status_expires (status, expires_at)`.
- **`payments`**
  - `id` (`UUID` PK)
  - `booking_id` (`UUID` UNIQUE NOT NULL FK → `payment_expectations(booking_id) ON DELETE RESTRICT` — enforces one logical payment per booking)
  - `booking_reference` (`VARCHAR(32)` NOT NULL), `user_id` (`UUID` NOT NULL), `user_email` (`VARCHAR(160)` NOT NULL), `show_id` (`UUID` NOT NULL)
  - `idempotency_key` (`VARCHAR(128)` NOT NULL, `CHECK (LENGTH(TRIM(idempotency_key)) > 0)`) and `request_hash` (`VARCHAR(64)` NOT NULL) with `uk_payments_user_idempotency UNIQUE (user_id, idempotency_key)`
  - `amount` (`NUMERIC(10,2)` NOT NULL `CHECK (amount > 0)`), `currency` (`VARCHAR(10)` NOT NULL), `payment_method` (`VARCHAR(40)` NOT NULL — `CARD`, `UPI`, `NET_BANKING`, `WALLET`)
  - `provider_name` (`VARCHAR(40)` NOT NULL), `provider_request_key` (`VARCHAR(128)` UNIQUE NOT NULL), `provider_payment_id` (`VARCHAR(128)` UNIQUE), `transaction_reference` (`VARCHAR(64)` UNIQUE)
  - `status` (`VARCHAR(20)` NOT NULL — `INITIATED`, `PROCESSING`, `SUCCEEDED`, `FAILED`), `chk_payments_paid_invariant` (`status <> 'SUCCEEDED' OR (transaction_reference IS NOT NULL AND paid_at IS NOT NULL)`)
  - `failure_reason` (`VARCHAR(255)`), reconciliation fields (`reconcile_attempts`, `max_reconcile_attempts` default `8`, `next_reconcile_at`, `locked_until`, `last_error`), `paid_at`, `failed_at`, `version` (`@Version`), `created_at`, `updated_at`
  - **Indexes**: `idx_payments_user_created (user_id, created_at DESC)`, `idx_payments_reconcile_poll (status, next_reconcile_at, locked_until)`.
- **`refunds`** (durable auto-refund / internal refund workflow with lease fencing and exponential backoff)
  - `id` (`UUID` PK), `payment_id` (`UUID` UNIQUE NOT NULL FK → `payments(id) ON DELETE RESTRICT`), `booking_id` (`UUID` UNIQUE NOT NULL FK → `payment_expectations(booking_id) ON DELETE RESTRICT`), `user_id` (`UUID` NOT NULL)
  - `idempotency_key` (`VARCHAR(128)` UNIQUE NOT NULL), `amount` (`NUMERIC(10,2)` NOT NULL `CHECK (amount > 0)`), `currency` (`VARCHAR(10)` NOT NULL)
  - `status` (`VARCHAR(20)` NOT NULL — `PENDING`, `PROCESSING`, `SUCCEEDED`, `FAILED`), `reason` (`VARCHAR(255)` NOT NULL), `trigger_event_id` (`UUID`), `trigger_event_type` (`VARCHAR(128)`)
  - `provider_name` (`VARCHAR(40)` NOT NULL), `provider_refund_id` (`VARCHAR(128)` UNIQUE), `refund_reference` (`VARCHAR(64)` UNIQUE) + `chk_refunds_succeeded_invariant` (`refund_reference IS NOT NULL AND refunded_at IS NOT NULL`)
  - Retry/lease fields (`retry_count`, `max_retries` default `6`, `next_attempt_at`, `locked_until`, `last_attempt_at`, `last_error`), `refunded_at`, `version` (`@Version`), `created_at`, `updated_at`
  - **Indexes**: `idx_refunds_poll (status, next_attempt_at, locked_until)`, `idx_refunds_user_created (user_id, created_at DESC)`.
- **`payment_callbacks`** (`id` PK, `provider_name`, `callback_id` with `uk_payment_callbacks_provider_callback UNIQUE (provider_name, callback_id)`, `payment_id` FK → `payments(id) ON DELETE RESTRICT`, `outcome` (`SUCCEEDED`/`FAILED`), `provider_payment_id`, `transaction_reference`, `received_at`; indexed by `idx_payment_callbacks_payment_id`).
- **`outbox_events`**, **`processed_events`** (`PaymentOutboxRelay` claims `PENDING` outbox rows via `FOR UPDATE SKIP LOCKED` with `PROCESSING` lease recovery fenced by both `status = 'PROCESSING'` and `locked_until = :expectedLockedUntil`; `PaymentBookingConsumer` inserts `processed_events` via `INSERT ... ON CONFLICT (event_id) DO NOTHING`).
- **Schema Status**: Flyway `V1__init_payments_schema.sql` implemented and verified on PostgreSQL 16 and H2 PostgreSQL mode.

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

## 3. Shared Reliability Tables & Redis Responsibilities

- **`outbox_events`**: `id` (`UUID` PK), `aggregate_type`, `aggregate_id`, `event_type`, `topic`, `payload` (`TEXT`), `status` (`PENDING`/`PROCESSING`/`PUBLISHED`/`FAILED` in `booking-service`, `seat-inventory-service`, and `payment-service`; `PENDING`/`PUBLISHED`/`FAILED` in `event-catalog-service`), `retry_count`, `created_at`, `published_at`, plus `locked_until` and `last_error` in `booking-service` (`V2`), `seat-inventory-service` (`V1`), and `payment-service` (`V1`).
- **`processed_events`**: `event_id` (`UUID` PK), `event_type`, `processed_at`, plus nullable `booking_id` (`UUID`) indexed by `idx_processed_events_booking_id` / `idx_payments_processed_booking` in `booking-service` (`V4`) and `payment-service` (`V1`), and `booking_id`/`show_id` in `seat-inventory-service` (`V1`).
- **Redis 7 Responsibilities**:
  - **Implemented (Phase 2 — `event-catalog-service`)**: Caches `catalog_cities` (15m TTL), `catalog_event_details` (5m TTL), and `catalog_event_shows` (2m TTL) with type-safe JSON serialization (`RedisCacheConfig`).
  - **Implemented (Phase 4.3 — `seat-inventory-service`)**: 5-minute atomic Lua seat lock keys (`screenly:seat-lock:{showId}:{seatNumber}` -> `bookingId`, `EX ttlSeconds`) with owner-safe Lua release and stale-key reconciliation against PostgreSQL. `booking-service` does not require Redis.
