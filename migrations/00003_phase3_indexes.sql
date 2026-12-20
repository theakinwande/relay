-- +goose Up
CREATE INDEX idx_jobs_scheduled_at ON jobs (scheduled_at)
    WHERE status = 'scheduled';

CREATE INDEX idx_jobs_processing_updated_at ON jobs (updated_at)
    WHERE status = 'processing';

-- +goose Down
DROP INDEX IF EXISTS idx_jobs_processing_updated_at;
DROP INDEX IF EXISTS idx_jobs_scheduled_at;
