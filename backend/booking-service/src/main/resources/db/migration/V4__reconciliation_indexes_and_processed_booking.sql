ALTER TABLE processed_events
    ADD COLUMN IF NOT EXISTS booking_id UUID;

CREATE INDEX IF NOT EXISTS idx_processed_events_booking_id
    ON processed_events (booking_id);

CREATE INDEX IF NOT EXISTS idx_outbox_aggregate_event
    ON outbox_events (aggregate_type, aggregate_id, event_type);

CREATE INDEX IF NOT EXISTS idx_recovery_tasks_type_poll
    ON booking_recovery_tasks (task_type, status, next_attempt_at, locked_until);
