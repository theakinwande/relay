-- +goose Up
-- Optional per-project schedule quota; NULL inherits QUOTA_MAX_SCHEDULES.
-- Overrides must be positive: zero (unlimited) is only valid for the global
-- default, so a project override can never silently disable a global cap.
ALTER TABLE projects
    ADD COLUMN max_schedules INTEGER
        CHECK (max_schedules IS NULL OR max_schedules > 0);

-- +goose Down
ALTER TABLE projects
    DROP COLUMN IF EXISTS max_schedules;
