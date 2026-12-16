-- +goose Up

ALTER TABLE events 
    ADD COLUMN status TEXT NOT NULL DEFAULT 'ACTIVE'
    CHECK (status IN ('ACTIVE','CANCELLED'));

CREATE INDEX idx_events_active_starts_at ON events(starts_at, id) WHERE status = 'ACTIVE';
CREATE INDEX idx_events_organizer_created ON events(organizer_id, created_at DESC);

-- +goose Down

DROP INDEX IF EXISTS idx_events_active_starts_at;
DROP INDEX IF EXISTS idx_events_organizer_created;

ALTER TABLE events
    DROP COLUMN IF EXISTS status;

