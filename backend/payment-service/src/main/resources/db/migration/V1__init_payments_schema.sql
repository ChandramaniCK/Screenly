CREATE TABLE IF NOT EXISTS payment_expectations (
    booking_id          UUID PRIMARY KEY,
    booking_reference   VARCHAR(32),
    user_id             UUID,
    user_email          VARCHAR(160),
    show_id             UUID,
    seat_numbers        TEXT,
    expected_amount     NUMERIC(10, 2),
    currency            VARCHAR(10),
    expires_at          TIMESTAMP WITH TIME ZONE,
    status              VARCHAR(20)              NOT NULL,
    terminal_event_type VARCHAR(128),
    terminal_reason     VARCHAR(255),
    terminal_at         TIMESTAMP WITH TIME ZONE,
    version             BIGINT                   NOT NULL DEFAULT 0,
    created_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT chk_payment_expectations_status CHECK (
        status IN ('OPEN', 'PAID', 'FAILED', 'CANCELLED', 'EXPIRED')
    ),
    CONSTRAINT chk_payment_expectations_amount CHECK (
        expected_amount IS NULL OR expected_amount > 0
    ),
    CONSTRAINT chk_payment_expectations_open_fields CHECK (
        status <> 'OPEN' OR (
            booking_reference IS NOT NULL
            AND user_id IS NOT NULL
            AND user_email IS NOT NULL
            AND show_id IS NOT NULL
            AND seat_numbers IS NOT NULL
            AND expected_amount IS NOT NULL
            AND expected_amount > 0
            AND currency IS NOT NULL
            AND expires_at IS NOT NULL
        )
    )
);

CREATE INDEX IF NOT EXISTS idx_payment_expectations_user_status
    ON payment_expectations (user_id, status);

CREATE INDEX IF NOT EXISTS idx_payment_expectations_status_expires
    ON payment_expectations (status, expires_at);

CREATE TABLE IF NOT EXISTS payments (
    id                    UUID PRIMARY KEY,
    booking_id            UUID                     NOT NULL UNIQUE REFERENCES payment_expectations (booking_id) ON DELETE RESTRICT,
    booking_reference     VARCHAR(32)              NOT NULL,
    user_id               UUID                     NOT NULL,
    user_email            VARCHAR(160)             NOT NULL,
    show_id               UUID                     NOT NULL,
    idempotency_key       VARCHAR(128)             NOT NULL,
    request_hash          VARCHAR(64)              NOT NULL,
    amount                NUMERIC(10, 2)           NOT NULL,
    currency              VARCHAR(10)              NOT NULL,
    payment_method        VARCHAR(40)              NOT NULL,
    provider_name         VARCHAR(40)              NOT NULL,
    provider_request_key  VARCHAR(128)             NOT NULL UNIQUE,
    provider_payment_id   VARCHAR(128)             UNIQUE,
    transaction_reference VARCHAR(64)              UNIQUE,
    status                VARCHAR(20)              NOT NULL,
    failure_reason        VARCHAR(255),
    reconcile_attempts    INT                      NOT NULL DEFAULT 0,
    max_reconcile_attempts INT                     NOT NULL DEFAULT 8,
    next_reconcile_at     TIMESTAMP WITH TIME ZONE,
    locked_until          TIMESTAMP WITH TIME ZONE,
    last_error            VARCHAR(500),
    paid_at               TIMESTAMP WITH TIME ZONE,
    failed_at             TIMESTAMP WITH TIME ZONE,
    version               BIGINT                   NOT NULL DEFAULT 0,
    created_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at            TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uk_payments_user_idempotency UNIQUE (user_id, idempotency_key),
    CONSTRAINT chk_payments_idempotency_not_blank CHECK (LENGTH(TRIM(idempotency_key)) > 0),
    CONSTRAINT chk_payments_amount CHECK (amount > 0),
    CONSTRAINT chk_payments_method CHECK (payment_method IN ('CARD', 'UPI', 'NET_BANKING', 'WALLET')),
    CONSTRAINT chk_payments_status CHECK (status IN ('INITIATED', 'PROCESSING', 'SUCCEEDED', 'FAILED')),
    CONSTRAINT chk_payments_reconcile_attempts CHECK (reconcile_attempts >= 0 AND max_reconcile_attempts > 0),
    CONSTRAINT chk_payments_paid_invariant CHECK (
        status <> 'SUCCEEDED' OR (transaction_reference IS NOT NULL AND paid_at IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_payments_user_created
    ON payments (user_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_payments_reconcile_poll
    ON payments (status, next_reconcile_at, locked_until);

CREATE TABLE IF NOT EXISTS refunds (
    id                 UUID PRIMARY KEY,
    payment_id         UUID                     NOT NULL UNIQUE REFERENCES payments (id) ON DELETE RESTRICT,
    booking_id         UUID                     NOT NULL UNIQUE REFERENCES payment_expectations (booking_id) ON DELETE RESTRICT,
    user_id            UUID                     NOT NULL,
    idempotency_key    VARCHAR(128)             NOT NULL UNIQUE,
    amount             NUMERIC(10, 2)           NOT NULL,
    currency           VARCHAR(10)              NOT NULL,
    status             VARCHAR(20)              NOT NULL DEFAULT 'PENDING',
    reason             VARCHAR(255)             NOT NULL,
    trigger_event_id   UUID,
    trigger_event_type VARCHAR(128),
    provider_name      VARCHAR(40)              NOT NULL,
    provider_refund_id VARCHAR(128)             UNIQUE,
    refund_reference   VARCHAR(64)              UNIQUE,
    retry_count        INT                      NOT NULL DEFAULT 0,
    max_retries        INT                      NOT NULL DEFAULT 6,
    next_attempt_at    TIMESTAMP WITH TIME ZONE NOT NULL,
    locked_until       TIMESTAMP WITH TIME ZONE,
    last_attempt_at    TIMESTAMP WITH TIME ZONE,
    last_error         VARCHAR(500),
    refunded_at        TIMESTAMP WITH TIME ZONE,
    version            BIGINT                   NOT NULL DEFAULT 0,
    created_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    updated_at         TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT chk_refunds_amount CHECK (amount > 0),
    CONSTRAINT chk_refunds_status CHECK (status IN ('PENDING', 'PROCESSING', 'SUCCEEDED', 'FAILED')),
    CONSTRAINT chk_refunds_retry CHECK (retry_count >= 0 AND max_retries > 0),
    CONSTRAINT chk_refunds_succeeded_invariant CHECK (
        status <> 'SUCCEEDED' OR (refund_reference IS NOT NULL AND refunded_at IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS idx_refunds_poll
    ON refunds (status, next_attempt_at, locked_until);

CREATE INDEX IF NOT EXISTS idx_refunds_user_created
    ON refunds (user_id, created_at DESC);

CREATE TABLE IF NOT EXISTS payment_callbacks (
    id                    UUID PRIMARY KEY,
    provider_name         VARCHAR(40)              NOT NULL,
    callback_id           VARCHAR(128)             NOT NULL,
    payment_id            UUID                     NOT NULL REFERENCES payments (id) ON DELETE RESTRICT,
    outcome               VARCHAR(20)              NOT NULL,
    provider_payment_id   VARCHAR(128),
    transaction_reference VARCHAR(64),
    received_at           TIMESTAMP WITH TIME ZONE NOT NULL,
    CONSTRAINT uk_payment_callbacks_provider_callback UNIQUE (provider_name, callback_id),
    CONSTRAINT chk_payment_callbacks_outcome CHECK (outcome IN ('SUCCEEDED', 'FAILED'))
);

CREATE INDEX IF NOT EXISTS idx_payment_callbacks_payment_id
    ON payment_callbacks (payment_id);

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
    CONSTRAINT chk_payments_outbox_status CHECK (status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED')),
    CONSTRAINT chk_payments_outbox_retry CHECK (retry_count >= 0)
);

CREATE INDEX IF NOT EXISTS idx_payments_outbox_claim
    ON outbox_events (status, locked_until, created_at);

CREATE INDEX IF NOT EXISTS idx_payments_outbox_aggregate_event
    ON outbox_events (aggregate_type, aggregate_id, event_type);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     UUID PRIMARY KEY,
    event_type   VARCHAR(128)             NOT NULL,
    booking_id   UUID,
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_payments_processed_booking
    ON processed_events (booking_id);
