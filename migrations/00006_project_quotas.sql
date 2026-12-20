-- +goose Up
ALTER TABLE projects
    ADD COLUMN max_active_jobs INTEGER
        CHECK (max_active_jobs IS NULL OR max_active_jobs > 0),
    ADD COLUMN max_queues INTEGER
        CHECK (max_queues IS NULL OR max_queues > 0),
    ADD COLUMN max_api_keys INTEGER
        CHECK (max_api_keys IS NULL OR max_api_keys > 0);

-- +goose Down
ALTER TABLE projects
    DROP COLUMN IF EXISTS max_api_keys,
    DROP COLUMN IF EXISTS max_queues,
    DROP COLUMN IF EXISTS max_active_jobs;
