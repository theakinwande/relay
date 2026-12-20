-- +goose Up
-- Job lifecycle timestamps and cancellation state.
ALTER TABLE jobs
    DROP CONSTRAINT IF EXISTS jobs_status_check,
    ADD CONSTRAINT jobs_status_check
        CHECK (status IN ('pending', 'scheduled', 'processing', 'completed', 'failed', 'dead', 'canceled'));

ALTER TABLE job_attempts
    DROP CONSTRAINT IF EXISTS job_attempts_status_check,
    ADD CONSTRAINT job_attempts_status_check
        CHECK (status IN ('processing', 'completed', 'failed', 'canceled'));

ALTER TABLE jobs
    ADD COLUMN dispatched_at TIMESTAMPTZ,
    ADD COLUMN finished_at TIMESTAMPTZ,
    ADD COLUMN canceled_at TIMESTAMPTZ;

-- Backfill dispatch time for pending jobs from their latest published event.
UPDATE jobs j
SET dispatched_at = (
    SELECT MAX(o.published_at)
    FROM outbox_events o
    WHERE o.job_id = j.id AND o.published_at IS NOT NULL
)
WHERE j.status = 'pending';

-- Backfill terminal finish time.
UPDATE jobs
SET finished_at = updated_at
WHERE status IN ('completed', 'failed', 'dead');

-- Queue-level configuration.
ALTER TABLE queues
    ADD COLUMN max_concurrency INTEGER
        CHECK (max_concurrency IS NULL OR (max_concurrency >= 1 AND max_concurrency <= 10000)),
    ADD COLUMN default_max_attempts INTEGER
        CHECK (default_max_attempts IS NULL OR (default_max_attempts >= 1 AND default_max_attempts <= 20)),
    ADD COLUMN retry_base_delay_ms BIGINT
        CHECK (retry_base_delay_ms IS NULL OR retry_base_delay_ms > 0),
    ADD COLUMN retry_max_delay_ms BIGINT
        CHECK (retry_max_delay_ms IS NULL OR retry_max_delay_ms > 0),
    ADD CONSTRAINT queues_retry_delay_bounds_check
        CHECK (retry_max_delay_ms IS NULL OR retry_base_delay_ms IS NULL OR retry_max_delay_ms >= retry_base_delay_ms);

-- Exactly one unpublished dispatch event per job prevents duplicate
-- publication storms from concurrent reconcilers/publishers.
CREATE UNIQUE INDEX idx_outbox_one_unpublished_dispatch
    ON outbox_events (job_id)
    WHERE published_at IS NULL AND event_type = 'job.dispatch';

CREATE INDEX idx_jobs_pending_dispatched_at ON jobs (dispatched_at, updated_at)
    WHERE status = 'pending';

CREATE INDEX idx_jobs_processing_queue ON jobs (queue_id)
    WHERE status = 'processing';

CREATE INDEX idx_jobs_finished_at ON jobs (finished_at)
    WHERE status IN ('completed', 'failed', 'dead', 'canceled');

-- +goose Down
DROP INDEX IF EXISTS idx_jobs_finished_at;
DROP INDEX IF EXISTS idx_jobs_processing_queue;
DROP INDEX IF EXISTS idx_jobs_pending_dispatched_at;
DROP INDEX IF EXISTS idx_outbox_one_unpublished_dispatch;

ALTER TABLE queues
    DROP CONSTRAINT IF EXISTS queues_retry_delay_bounds_check,
    DROP COLUMN IF EXISTS retry_max_delay_ms,
    DROP COLUMN IF EXISTS retry_base_delay_ms,
    DROP COLUMN IF EXISTS default_max_attempts,
    DROP COLUMN IF EXISTS max_concurrency;

ALTER TABLE jobs
    DROP COLUMN IF EXISTS canceled_at,
    DROP COLUMN IF EXISTS finished_at,
    DROP COLUMN IF EXISTS dispatched_at;

ALTER TABLE job_attempts
    DROP CONSTRAINT IF EXISTS job_attempts_status_check,
    ADD CONSTRAINT job_attempts_status_check
        CHECK (status IN ('processing', 'completed', 'failed'));

ALTER TABLE jobs
    DROP CONSTRAINT IF EXISTS jobs_status_check,
    ADD CONSTRAINT jobs_status_check
        CHECK (status IN ('pending', 'scheduled', 'processing', 'completed', 'failed', 'dead'));
