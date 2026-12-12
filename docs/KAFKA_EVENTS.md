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

| Topic Name | Partition Key | Producer | Consumers (Group IDs) | Dead Letter Topic |
| :--- | :--- | :--- | :--- | :--- |
| `screenly.catalog.show-created` | `showId` | `event-catalog-service` | `seat-inventory-service` (`inventory-group`) | `screenly.catalog.show-created.DLT` |
| `screenly.booking.created` | `bookingId` | `booking-service` | `seat-inventory-service` (`inventory-group`) | `screenly.booking.created.DLT` |
| `screenly.inventory.seats-reserved` | `bookingId` | `seat-inventory-service` | `booking-service` (`booking-group`), `payment-service` (`payment-group`) | `screenly.inventory.seats-reserved.DLT` |
| `screenly.inventory.seats-reservation-failed` | `bookingId` | `seat-inventory-service` | `booking-service` (`booking-group`) | `screenly.inventory.seats-reservation-failed.DLT` |
| `screenly.inventory.seats-expired` | `bookingId` | `seat-inventory-service` | `booking-service` (`booking-group`), `payment-service` (`payment-group`) | `screenly.inventory.seats-expired.DLT` |
| `screenly.payment.success` | `bookingId` | `payment-service` | `seat-inventory-service` (`inventory-group`), `booking-service` (`booking-group`) | `screenly.payment.success.DLT` |
| `screenly.payment.failed` | `bookingId` | `payment-service` | `seat-inventory-service` (`inventory-group`), `booking-service` (`booking-group`), `notification-service` (`notification-group`) | `screenly.payment.failed.DLT` |
| `screenly.booking.confirmed` | `bookingId` | `booking-service` | `notification-service` (`notification-group`) | `screenly.booking.confirmed.DLT` |
| `screenly.booking.cancelled` | `bookingId` | `booking-service` | `seat-inventory-service` (`inventory-group`), `payment-service` (`payment-group`), `notification-service` (`notification-group`) | `screenly.booking.cancelled.DLT` |
| `screenly.booking.expired` | `bookingId` | `booking-service` | `notification-service` (`notification-group`) | `screenly.booking.expired.DLT` |

---

## 3. Event Payload Schemas (Defined in `screenly-common`)

- `ShowCreatedEvent`: `(showId, eventId, eventTitle, category, venueId, venueName, city, screenId, screenName, startTime, List<SeatDefinition>)`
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

### Happy Path
```text
User ──► POST /api/bookings ──► Booking DB (PENDING_SEAT_LOCK) + Outbox(BookingCreated)
                                       │
                                       ▼
                        SeatInventory (Redis Lua Lock + DB LOCKED) + Outbox(SeatsReserved)
                                       │
                        ┌──────────────┴──────────────┐
                        ▼                             ▼
           Booking (AWAITING_PAYMENT)     Payment (expectation = OPEN)
                        │
User ──► POST /api/payments ──► Payment DB (SUCCESS) + Outbox(PaymentSuccess)
                                       │
                        ┌──────────────┴──────────────┐
                        ▼                             ▼
           SeatInventory (BOOKED)         Booking (CONFIRMED) + Outbox(BookingConfirmed)
                                                      │
                                                      ▼
                                         Notification (Generate Ticket + Send SMTP Email)
```

### Compensating Flows
- **Seat Unavailable**: `BookingCreated` → `SeatsReservationFailedEvent` → `Booking(FAILED)`.
- **Payment Failed**: `PaymentFailedEvent` → `SeatInventory(Release DB LOCKED → AVAILABLE & Delete Redis keys)` + `Booking(CANCELLED)` + `Notification(Failure Email)`.
- **5-Minute Timeout**: `SeatInventory Sweeper` → `SeatsExpiredEvent` → `Booking(EXPIRED)` + `Payment(expectation = EXPIRED)` + `Notification(Expiry Notice)`.
