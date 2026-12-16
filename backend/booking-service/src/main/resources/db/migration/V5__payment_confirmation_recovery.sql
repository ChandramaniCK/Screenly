ALTER TABLE booking_recovery_tasks
    DROP CONSTRAINT IF EXISTS chk_recovery_task_type;

ALTER TABLE booking_recovery_tasks
    ADD CONSTRAINT chk_recovery_task_type
    CHECK (task_type IN ('STALE_LOCK_RECONCILE', 'SEAT_RELEASE', 'PAYMENT_CONFIRM', 'PAYMENT_RECONCILE'));

ALTER TABLE booking_recovery_tasks
    ADD COLUMN IF NOT EXISTS source_event_id UUID;

ALTER TABLE booking_recovery_tasks
    ADD COLUMN IF NOT EXISTS source_event_type VARCHAR(128);

ALTER TABLE booking_recovery_tasks
    ADD COLUMN IF NOT EXISTS transaction_reference VARCHAR(64);
