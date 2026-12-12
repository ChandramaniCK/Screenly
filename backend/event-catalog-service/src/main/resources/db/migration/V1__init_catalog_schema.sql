CREATE TABLE IF NOT EXISTS cities (
    id     UUID PRIMARY KEY,
    name   VARCHAR(80) NOT NULL UNIQUE,
    state  VARCHAR(80) NOT NULL,
    active BOOLEAN     NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS venues (
    id         UUID PRIMARY KEY,
    city_id    UUID         NOT NULL REFERENCES cities (id),
    name       VARCHAR(150) NOT NULL,
    address    TEXT         NOT NULL,
    created_at TIMESTAMPTZ  NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_venues_city_id ON venues (city_id);

CREATE TABLE IF NOT EXISTS screens (
    id          UUID PRIMARY KEY,
    venue_id    UUID        NOT NULL REFERENCES venues (id),
    name        VARCHAR(80) NOT NULL,
    total_seats INT         NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_screens_venue_id ON screens (venue_id);

CREATE TABLE IF NOT EXISTS screen_seat_templates (
    id            UUID PRIMARY KEY,
    screen_id     UUID           NOT NULL REFERENCES screens (id) ON DELETE CASCADE,
    seat_number   VARCHAR(16)    NOT NULL,
    row_label     VARCHAR(8)     NOT NULL,
    column_number INT            NOT NULL,
    seat_tier     VARCHAR(30)    NOT NULL,
    default_price NUMERIC(10, 2) NOT NULL,
    CONSTRAINT uk_screen_seat UNIQUE (screen_id, seat_number)
);

CREATE TABLE IF NOT EXISTS events (
    id               UUID PRIMARY KEY,
    title            VARCHAR(200)   NOT NULL,
    category         VARCHAR(40)    NOT NULL,
    description      TEXT           NOT NULL,
    language         VARCHAR(50)    NOT NULL,
    duration_minutes INT            NOT NULL,
    age_rating       VARCHAR(20)    NOT NULL,
    poster_url       TEXT,
    base_price       NUMERIC(10, 2) NOT NULL,
    status           VARCHAR(20)    NOT NULL,
    created_at       TIMESTAMPTZ    NOT NULL,
    updated_at       TIMESTAMPTZ    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_category_status ON events (category, status);

CREATE TABLE IF NOT EXISTS shows (
    id               UUID PRIMARY KEY,
    event_id         UUID          NOT NULL REFERENCES events (id),
    screen_id        UUID          NOT NULL REFERENCES screens (id),
    show_date        DATE          NOT NULL,
    start_time       TIMESTAMPTZ   NOT NULL,
    end_time         TIMESTAMPTZ   NOT NULL,
    price_multiplier NUMERIC(5, 2) NOT NULL DEFAULT 1.00,
    status           VARCHAR(20)   NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_shows_event_date ON shows (event_id, show_date, status);
CREATE INDEX IF NOT EXISTS idx_shows_screen_time ON shows (screen_id, start_time);

CREATE TABLE IF NOT EXISTS outbox_events (
    id             UUID PRIMARY KEY,
    aggregate_type VARCHAR(64)  NOT NULL,
    aggregate_id   VARCHAR(128) NOT NULL,
    event_type     VARCHAR(128) NOT NULL,
    topic          VARCHAR(128) NOT NULL,
    payload        TEXT         NOT NULL,
    status         VARCHAR(20)  NOT NULL,
    retry_count    INT          NOT NULL DEFAULT 0,
    created_at     TIMESTAMPTZ  NOT NULL,
    published_at   TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_catalog_outbox_pending ON outbox_events (status, created_at);
