CREATE TABLE IF NOT EXISTS bookings (
    id                    UUID PRIMARY KEY,
    booking_reference     VARCHAR(32)              NOT NULL UNIQUE,
    user_id               UUID                     NOT NULL,
    user_email            VARCHAR(160)             NOT NULL,
    show_id               UUID                     NOT NULL,
    event_id              UUID                     NOT NULL,
    event_title           VARCHAR(200)             NOT NULL,
    venue_name            VARCHAR(150)             NOT NULL,
    screen_name           VARCHAR(80)              NOT NULL,
    show_start_time       TIMESTAMP WITH TIME ZONE NOT NULL,
    total_amount          NUMERIC(10, 2)           NOT NULL,
    currency              VARCHAR(10)              NOT NULL,
    status                VARCHAR(30)              NOT NULL,
    failure_reason        VARCHAR(255),
    transaction_reference VARCHAR(64),
    expires_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    confirmed_at          TIMESTAMP WITH TIME ZONE,
    cancelled_at          TIMESTAMP WITH TIME ZONE,
    version               BIGINT                   NOT NULL DEFAULT 0,
    created_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at            TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_bookings_user_created ON bookings (user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_bookings_status_expires ON bookings (status, expires_at);
CREATE INDEX IF NOT EXISTS idx_bookings_show_id ON bookings (show_id);

CREATE TABLE IF NOT EXISTS booking_seats (
    id          UUID PRIMARY KEY,
    booking_id  UUID           NOT NULL REFERENCES bookings (id) ON DELETE CASCADE,
    seat_number VARCHAR(16)    NOT NULL,
    seat_tier   VARCHAR(30)    NOT NULL,
    price       NUMERIC(10, 2) NOT NULL,
    CONSTRAINT uk_booking_seat UNIQUE (booking_id, seat_number)
);

CREATE INDEX IF NOT EXISTS idx_booking_seats_booking_id ON booking_seats (booking_id);

CREATE TABLE IF NOT EXISTS outbox_events (
    id             UUID PRIMARY KEY,
    aggregate_type VARCHAR(64)              NOT NULL,
    aggregate_id   VARCHAR(128)             NOT NULL,
    event_type     VARCHAR(128)             NOT NULL,
    topic          VARCHAR(128)             NOT NULL,
    payload        TEXT                     NOT NULL,
    status         VARCHAR(20)              NOT NULL,
    retry_count    INT                      NOT NULL DEFAULT 0,
    created_at     TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at   TIMESTAMP WITH TIME ZONE
);

CREATE INDEX IF NOT EXISTS idx_bookings_outbox_pending ON outbox_events (status, created_at);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     UUID PRIMARY KEY,
    event_type   VARCHAR(128)             NOT NULL,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);
