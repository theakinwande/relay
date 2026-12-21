-- +goose Up
ALTER TABLE jobs ADD COLUMN correlation_id VARCHAR(128) NOT NULL DEFAULT '';

-- +goose Down
ALTER TABLE jobs DROP COLUMN IF EXISTS correlation_id;
