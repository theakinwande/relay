-- +goose Up
-- Track when a due schedule was last attempted so a persistently failing
-- schedule rotates behind other due schedules instead of starving them.
ALTER TABLE schedules ADD COLUMN last_attempt_at TIMESTAMPTZ;

-- +goose Down
ALTER TABLE schedules DROP COLUMN IF EXISTS last_attempt_at;
