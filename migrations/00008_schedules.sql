-- +goose Up
CREATE TABLE schedules (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    cron VARCHAR(128) NOT NULL,
    queue VARCHAR(100) NOT NULL,
    task_name VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    priority INTEGER NOT NULL DEFAULT 0
        CHECK (priority >= 0 AND priority <= 10),
    max_attempts INTEGER NOT NULL DEFAULT 3
        CHECK (max_attempts >= 1 AND max_attempts <= 20),
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    next_run_at TIMESTAMPTZ,
    last_run_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_schedules_project_id ON schedules (project_id, created_at DESC, id DESC);
CREATE INDEX idx_schedules_due ON schedules (next_run_at)
    WHERE enabled = TRUE AND next_run_at IS NOT NULL;

CREATE TABLE scheduled_occurrences (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    schedule_id UUID NOT NULL REFERENCES schedules(id) ON DELETE CASCADE,
    project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    scheduled_for TIMESTAMPTZ NOT NULL,
    job_id UUID REFERENCES jobs(id) ON DELETE SET NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (schedule_id, scheduled_for)
);

CREATE INDEX idx_scheduled_occurrences_job_id ON scheduled_occurrences (job_id);
CREATE INDEX idx_scheduled_occurrences_project_id ON scheduled_occurrences (project_id);

-- +goose Down
DROP TABLE IF EXISTS scheduled_occurrences;
DROP TABLE IF EXISTS schedules;
