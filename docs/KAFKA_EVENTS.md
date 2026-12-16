# Kafka Events & Saga Flows — Screenly

## 1. Standard Event Envelope

Every Kafka message uses `com.screenly.common.event.EventEnvelope<T>`:

```json
{
  "eventId": "550e8400-e29b-41d4-a716-446655440000",
  "eventType": "BookingCreatedEvent",
  "correlationId": "b8c9d0e1-2345-6789-abcd-ef0123456789",
  "occurredAt": "2026-12-12T00:00:00Z",
  "source": "booking-service",
  "payload": {}
}
```

---

## 2. Topic Catalog, Producers, Consumers & DLTs

`booking-service` (`KafkaTopicConfig`), `event-catalog-service` (`KafkaTopicConfig`), and `seat-inventory-service` (`KafkaTopicConfig`) explicitly provision their owned topics and `.DLT` topics with `3` partitions and replication factor `1`. Topics marked Phase 5–6 are defined in `KafkaTopics` (`screenly-common`) and await Payment/Notification service implementation.

| Topic Name | Partition Key | Producer | Consumers (Group IDs) | Dead Letter Topic | Status |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `screenly.catalog.show-created` | `showId` | `event-catalog-service` | `seat-inventory-service` (`inventory-group`) | `screenly.catalog.show-created.DLT` | Live end-to-end |
| `screenly.booking.seat-reservation-requested` | `bookingId` | `booking-service` (`ASYNC_EVENT` mode only) | `seat-inventory-service` (`inventory-group`) | `screenly.booking.seat-reservation-requested.DLT` | Live end-to-end |
| `screenly.booking.created` | `bookingId` | `booking-service` (uniform payment-window & lifecycle event across both `SYNC_HTTP` and `ASYNC_EVENT` upon entering `AWAITING_PAYMENT`) | `payment-service` (`payment-group` primary `payment_expectations` source), Notification / Analytics consumers | `screenly.booking.created.DLT` | Producer live; Phase 5–6 consumers pending |
| `screenly.inventory.seats-reserved` | `bookingId` | `seat-inventory-service` (`ASYNC_EVENT` mode) | `booking-service` (`booking-group`), optional `payment-service` (`payment-group`) | `screenly.inventory.seats-reserved.DLT` | Live (`booking-service` + `seat-inventory-service` `ASYNC_EVENT`); `payment-service` Phase 5 |
| `screenly.inventory.seats-reservation-failed` | `bookingId` | `seat-inventory-service` | `booking-service` (`booking-group`) | `screenly.inventory.seats-reservation-failed.DLT` | Live end-to-end |
| `screenly.inventory.seats-expired` | `bookingId` | `seat-inventory-service` | `booking-service` (`booking-group`), `payment-service` (`payment-group`) | `screenly.inventory.seats-expired.DLT` | Live (`booking-service` + `seat-inventory-service`); `payment-service` Phase 5 |
| `screenly.payment.success` | `bookingId` | `payment-service` *(Phase 5)* | `booking-service` (`booking-group`) -> `CONFIRMING_PAYMENT` + Inventory confirm + `PAYMENT_CONFIRM`/`PAYMENT_RECONCILE` | `screenly.payment.success.DLT` | `booking-service` consumer + `.DLT` live; producer Phase 5 |
| `screenly.payment.failed` | `bookingId` | `payment-service` *(Phase 5)* | `seat-inventory-service` (`inventory-group`), `booking-service` (`booking-group`), `notification-service` (`notification-group`) | `screenly.payment.failed.DLT` | `booking-service` + `seat-inventory-service` consumers live; producer Phase 5 |
| `screenly.booking.confirmed` | `bookingId` | `booking-service` | `notification-service` (`notification-group`) | `screenly.booking.confirmed.DLT` | Producer live on payment confirmation; consumer Phase 6 |
| `screenly.booking.cancelled` | `bookingId` | `booking-service` | `seat-inventory-service` (`inventory-group`), `payment-service` (`payment-group`), `notification-service` (`notification-group`) | `screenly.booking.cancelled.DLT` | Live (`booking-service` + `seat-inventory-service`); Phases 5–6 pending |
| `screenly.booking.expired` | `bookingId` | `booking-service` | `seat-inventory-service` (`inventory-group`), `notification-service` (`notification-group`) | `screenly.booking.expired.DLT` | Live (`booking-service` + `seat-inventory-service`); Phase 6 pending |

---

## 3. Event Payload Schemas (`screenly-common` & `booking-service`)

- `ShowCreatedEvent`: `(showId, eventId, eventTitle, category, venueId, venueName, city, screenId, screenName, startTime, List<SeatDefinition>)`
- `SeatReservationRequestedEvent` (`booking-service`): `(bookingId, bookingReference, userId, userEmail, showId, List<String> seatNumbers, totalAmount, currency, expiresAt)`
- `BookingCreatedEvent`: `(bookingId, bookingReference, userId, userEmail, showId, List<String> seatNumbers, totalAmount, currency, expiresAt)`
- `SeatsReservedEvent`: `(bookingId, bookingReference, userId, userEmail, showId, List<String> seatNumbers, totalAmount, currency, lockExpiresAt)`
- `SeatsReservationFailedEvent`: `(bookingId, bookingReference, showId, requestedSeats, conflictingSeats, reason)`
- `SeatsExpiredEvent`: `(bookingId, showId, seatNumbers, expiredAt)`
- `PaymentSuccessEvent`: `(paymentId, bookingId, bookingReference, userId, userEmail, amount, currency, transactionReference, paidAt)`
- `PaymentFailedEvent`: `(paymentId, bookingId, bookingReference, userId, userEmail, amount, currency, failureReason, failedAt)`
- `BookingConfirmedEvent`: `(bookingId, bookingReference, userId, userEmail, showId, seatNumbers, totalAmount, currency, transactionReference, confirmedAt)`
- `BookingCancelledEvent`: `(bookingId, bookingReference, userId, userEmail, showId, seatNumbers, reason, cancelledAt)`
- `BookingExpiredEvent`: `(bookingId, bookingReference, userId, userEmail, showId, expiredAt)`

---

## 4. End-to-End Saga Workflows

### Happy Path (`SYNC_HTTP` Default & `ASYNC_EVENT`)
```text
SYNC_HTTP (default):
User ─► POST /api/bookings ─► Booking DB (PENDING_SEAT_LOCK)
                                  │
                                  ▼ (Outside TX: POST /api/inventory/reservations)
                            SeatInventory (201 RESERVED)
                                  │
                                  ▼
                            Booking (AWAITING_PAYMENT) + Outbox(BookingCreatedEvent)

ASYNC_EVENT:
User ─► POST /api/bookings ─► Booking DB (PENDING_SEAT_LOCK) + Outbox(SeatReservationRequestedEvent)
                                  │
                                  ▼ (SeatInventory consumer + Outbox)
                            SeatsReservedEvent
                                  │
                                  ▼
                            Booking (AWAITING_PAYMENT) + Outbox(BookingCreatedEvent)

Downstream Payment & Notification (Phases 5–6):
User ─► POST /api/payments ─► Payment DB (SUCCESS) + Outbox(PaymentSuccessEvent)
                                  │
                                  ▼
                            BookingSagaConsumer ─► POST /api/inventory/reservations/{id}/confirm (BOOKED)
                                                └─► Booking (CONFIRMED) + Outbox(BookingConfirmedEvent)
                                                     └─► Notification (Generate Ticket + Send SMTP Email)
```

### Compensating Flows
- **Seat Unavailable**: `SYNC_HTTP` `409` → `Booking(FAILED)` (zero outbox reservation events); `ASYNC_EVENT` `SeatsReservationFailedEvent` → `Booking(FAILED)`.
- **Ambiguous Timeout / Late Reservation**: Timeout on `SYNC_HTTP` marks `FAILED` + durable `SEAT_RELEASE` task; late `SeatsReservedEvent` on `CANCELLED`/`EXPIRED`/`FAILED` triggers durable `SEAT_RELEASE` HTTP compensation.
- **Payment Failed *(Phase 5)***: `PaymentFailedEvent` → `SeatInventory(Release DB LOCKED → AVAILABLE & Delete Redis keys)` + `Booking(CANCELLED + durable SEAT_RELEASE)` + `Notification(Failure Email)`.
- **5-Minute Timeout Expiration**: `SeatReservationExpirationScheduler` emits `SeatsExpiredEvent`, `BookingExpirationScheduler` emits `BookingExpiredEvent` + durable `SEAT_RELEASE`; both converge idempotently and never release `CONFIRMED` holds.

---

## 5. Booking Service Outbox & Consumer Reliability (Phase 3.2.1)

- **Reservation Trigger vs Lifecycle Event Separation**:
  - `SeatReservationRequestedEvent` (`screenly.booking.seat-reservation-requested`) is emitted strictly in `ASYNC_EVENT` mode; `SYNC_HTTP` reservations use `POST /api/inventory/reservations` and leave zero reservation-trigger events in `outbox_events` on `409`/`400`/`404` rejections.
  - `BookingCreatedEvent` (`screenly.booking.created`) is emitted once a booking transitions into `AWAITING_PAYMENT` (with seats locked), keeping lifecycle/analytics events cleanly separated from reservation commands.
- **Short-Transaction Lease-Based Outbox (`BookingOutboxWriter` & `BookingOutboxRelay`)**:
  - **TX1**: Recovers expired `PROCESSING` leases (`locked_until < now`), claims a bounded `PENDING` batch using PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED`, marks claimed rows `PROCESSING` with `locked_until`, and commits immediately before any Kafka I/O.
  - **Outside TX**: Sends each claimed payload (`EventEnvelope` preserving the original `eventId`) to Kafka with `send-timeout-ms` (`3000ms`), restoring thread interruption on `InterruptedException`.
  - **TX2**: Conditionally marks `PUBLISHED` (`WHERE status = 'PROCESSING'`) or increments `retry_count` / sets `PENDING` or `FAILED` (`screenly.outbox.max-retries: 5`) while incrementing Micrometer counter `screenly.booking.outbox.failed`.
- **Idempotent Saga Consumers (`BookingSagaConsumer` & `KafkaConsumerConfig`)**:
  - Consumes `screenly.inventory.seats-reserved`, `screenly.inventory.seats-reservation-failed`, and `screenly.inventory.seats-expired` under consumer group `booking-group`.
  - Records `eventId` via PostgreSQL `INSERT INTO processed_events ... ON CONFLICT (event_id) DO NOTHING` inside the same database transaction as state updates, treating concurrent duplicate deliveries as harmless no-ops rather than sending them to `.DLT`.
  - Exponential backoff (`1s` initial, `2.0x` multiplier, `4s` max interval, `7s` max elapsed) routes unrecoverable failures and non-retryable deserialization/validation errors to `<topic>.DLT`, falling back to producer default partitioning (`-1`) if partition counts differ.
