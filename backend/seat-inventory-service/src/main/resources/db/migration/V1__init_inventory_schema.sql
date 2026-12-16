CREATE TABLE IF NOT EXISTS show_inventories (
    show_id         UUID PRIMARY KEY,
    event_id        UUID                     NOT NULL,
    screen_id       UUID                     NOT NULL,
    show_start_time TIMESTAMP WITH TIME ZONE NOT NULL,
    total_seats     INT                      NOT NULL,
    status          VARCHAR(20)              NOT NULL DEFAULT 'ACTIVE',
    version         BIGINT                   NOT NULL DEFAULT 0,
    created_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT chk_show_inventories_total_seats CHECK (total_seats > 0),
    CONSTRAINT chk_show_inventories_status CHECK (status IN ('ACTIVE', 'CANCELLED'))
);

CREATE INDEX IF NOT EXISTS idx_show_inventories_status_start
    ON show_inventories (status, show_start_time);

CREATE TABLE IF NOT EXISTS seat_reservations (
    id              UUID PRIMARY KEY,
    booking_id      UUID                     NOT NULL UNIQUE,
    show_id         UUID                     NOT NULL REFERENCES show_inventories (show_id) ON DELETE RESTRICT,
    idempotency_key VARCHAR(128),
    request_hash    VARCHAR(64),
    status          VARCHAR(20)              NOT NULL,
    seat_count      INT                      NOT NULL,
    expires_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    confirmed_at    TIMESTAMP WITH TIME ZONE,
    released_at     TIMESTAMP WITH TIME ZONE,
    expired_at      TIMESTAMP WITH TIME ZONE,
    release_reason  VARCHAR(255),
    version         BIGINT                   NOT NULL DEFAULT 0,
    created_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uk_reservation_show_idempotency UNIQUE (show_id, idempotency_key),
    CONSTRAINT chk_seat_reservations_idempotency_not_blank CHECK (idempotency_key IS NULL OR LENGTH(TRIM(idempotency_key)) > 0),
    CONSTRAINT chk_seat_reservations_status CHECK (status IN ('RESERVED', 'CONFIRMED', 'RELEASED', 'EXPIRED')),
    CONSTRAINT chk_seat_reservations_seat_count CHECK (seat_count > 0)
);

CREATE INDEX IF NOT EXISTS idx_seat_reservations_status_expires
    ON seat_reservations (status, expires_at);

CREATE INDEX IF NOT EXISTS idx_seat_reservations_show_status
    ON seat_reservations (show_id, status);

CREATE TABLE IF NOT EXISTS show_seats (
    id                    UUID PRIMARY KEY,
    show_id               UUID                     NOT NULL REFERENCES show_inventories (show_id) ON DELETE CASCADE,
    seat_number           VARCHAR(16)              NOT NULL,
    row_label             VARCHAR(8)               NOT NULL,
    column_number         INT                      NOT NULL,
    seat_tier             VARCHAR(30)              NOT NULL,
    price                 NUMERIC(10, 2)           NOT NULL,
    status                VARCHAR(20)              NOT NULL DEFAULT 'AVAILABLE',
    active_reservation_id UUID                     REFERENCES seat_reservations (id) ON DELETE RESTRICT,
    locked_by_booking_id  UUID,
    lock_expires_at       TIMESTAMP WITH TIME ZONE,
    booked_at             TIMESTAMP WITH TIME ZONE,
    version               BIGINT                   NOT NULL DEFAULT 0,
    created_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uk_show_seat UNIQUE (show_id, seat_number),
    CONSTRAINT chk_show_seat_col CHECK (column_number > 0),
    CONSTRAINT chk_show_seat_price CHECK (price >= 0),
    CONSTRAINT chk_show_seat_status CHECK (status IN ('AVAILABLE', 'LOCKED', 'BOOKED')),
    CONSTRAINT chk_show_seat_hold_state CHECK (
        (status = 'AVAILABLE' AND active_reservation_id IS NULL AND locked_by_booking_id IS NULL AND lock_expires_at IS NULL AND booked_at IS NULL)
        OR (status = 'LOCKED' AND active_reservation_id IS NOT NULL AND locked_by_booking_id IS NOT NULL AND lock_expires_at IS NOT NULL AND booked_at IS NULL)
        OR (status = 'BOOKED' AND active_reservation_id IS NOT NULL AND locked_by_booking_id IS NOT NULL AND booked_at IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_show_seats_show_status
    ON show_seats (show_id, status);

CREATE INDEX IF NOT EXISTS idx_show_seats_status_expires
    ON show_seats (status, lock_expires_at);

CREATE INDEX IF NOT EXISTS idx_show_seats_active_reservation
    ON show_seats (active_reservation_id);

CREATE TABLE IF NOT EXISTS seat_reservation_items (
    id             UUID PRIMARY KEY,
    reservation_id UUID                     NOT NULL REFERENCES seat_reservations (id) ON DELETE CASCADE,
    show_seat_id   UUID                     NOT NULL REFERENCES show_seats (id) ON DELETE RESTRICT,
    seat_number    VARCHAR(16)              NOT NULL,
    created_at     TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uk_reservation_item_seat UNIQUE (reservation_id, show_seat_id),
    CONSTRAINT uk_reservation_item_seat_number UNIQUE (reservation_id, seat_number)
);

CREATE INDEX IF NOT EXISTS idx_reservation_items_reservation_id
    ON seat_reservation_items (reservation_id);

CREATE INDEX IF NOT EXISTS idx_reservation_items_show_seat_id
    ON seat_reservation_items (show_seat_id);

CREATE TABLE IF NOT EXISTS outbox_events (
    id             UUID PRIMARY KEY,
    aggregate_type VARCHAR(64)              NOT NULL,
    aggregate_id   VARCHAR(128)             NOT NULL,
    event_type     VARCHAR(128)             NOT NULL,
    topic          VARCHAR(128)             NOT NULL,
    payload        TEXT                     NOT NULL,
    status         VARCHAR(20)              NOT NULL DEFAULT 'PENDING',
    retry_count    INT                      NOT NULL DEFAULT 0,
    locked_until   TIMESTAMP WITH TIME ZONE,
    last_error     VARCHAR(500),
    created_at     TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at   TIMESTAMP WITH TIME ZONE,
    CONSTRAINT chk_inventory_outbox_status CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT chk_inventory_outbox_retry CHECK (retry_count >= 0)
);

CREATE INDEX IF NOT EXISTS idx_inventory_outbox_claim
    ON outbox_events (status, locked_until, created_at);

CREATE INDEX IF NOT EXISTS idx_inventory_outbox_aggregate_event
    ON outbox_events (aggregate_type, aggregate_id, event_type);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     UUID PRIMARY KEY,
    event_type   VARCHAR(128)             NOT NULL,
    booking_id   UUID,
    show_id      UUID,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_inventory_processed_booking
    ON processed_events (booking_id);

CREATE INDEX IF NOT EXISTS idx_inventory_processed_show
    ON processed_events (show_id);
