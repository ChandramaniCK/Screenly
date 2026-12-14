ALTER TABLE bookings ADD COLUMN IF NOT EXISTS idempotency_key VARCHAR(128);
ALTER TABLE bookings ADD COLUMN IF NOT EXISTS request_hash VARCHAR(64);

ALTER TABLE bookings
    ADD CONSTRAINT uk_bookings_user_idempotency UNIQUE (user_id, idempotency_key);

ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS locked_until TIMESTAMP WITH TIME ZONE;
ALTER TABLE outbox_events ADD COLUMN IF NOT EXISTS last_error VARCHAR(500);

CREATE INDEX IF NOT EXISTS idx_bookings_outbox_claim
    ON outbox_events (status, locked_until, created_at);
