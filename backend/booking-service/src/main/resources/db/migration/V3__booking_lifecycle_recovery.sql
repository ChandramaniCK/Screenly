ALTER TABLE bookings
    ADD COLUMN IF NOT EXISTS reservation_mode VARCHAR(20) NOT NULL DEFAULT 'SYNC_HTTP';

ALTER TABLE bookings
    ADD COLUMN IF NOT EXISTS expired_at TIMESTAMP WITH TIME ZONE NULL;

CREATE INDEX IF NOT EXISTS idx_bookings_stale_lock
    ON bookings (status, created_at);

CREATE TABLE IF NOT EXISTS booking_recovery_tasks (
    id              UUID PRIMARY KEY,
    booking_id      UUID                     NOT NULL REFERENCES bookings (id) ON DELETE CASCADE,
    task_type       VARCHAR(40)              NOT NULL,
    idempotency_key VARCHAR(128)             NOT NULL,
    reason          VARCHAR(255),
    status          VARCHAR(20)              NOT NULL,
    retry_count     INT                      NOT NULL DEFAULT 0,
    max_retries     INT                      NOT NULL DEFAULT 6,
    next_attempt_at TIMESTAMP WITH TIME ZONE NOT NULL,
    locked_until    TIMESTAMP WITH TIME ZONE,
    last_attempt_at TIMESTAMP WITH TIME ZONE,
    last_error      VARCHAR(500),
    created_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at      TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uk_recovery_booking_task UNIQUE (booking_id, task_type),
    CONSTRAINT chk_recovery_retry_count CHECK (retry_count >= 0),
    CONSTRAINT chk_recovery_max_retries CHECK (max_retries > 0),
    CONSTRAINT chk_recovery_task_type CHECK (task_type IN ('STALE_LOCK_RECONCILE', 'SEAT_RELEASE')),
    CONSTRAINT chk_recovery_status CHECK (status IN ('PENDING', 'PROCESSING', 'SUCCEEDED', 'FAILED'))
);

CREATE INDEX IF NOT EXISTS idx_recovery_tasks_poll
    ON booking_recovery_tasks (status, next_attempt_at, locked_until);
