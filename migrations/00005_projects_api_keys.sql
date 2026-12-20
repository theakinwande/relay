-- +goose Up
CREATE TABLE projects (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name VARCHAR(100) NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE api_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id UUID NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    name VARCHAR(100) NOT NULL DEFAULT '',
    prefix VARCHAR(32) NOT NULL,
    key_hash VARCHAR(64) NOT NULL UNIQUE,
    revoked_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_api_keys_project_id ON api_keys (project_id);

-- Default project owns all pre-existing queues and jobs.
INSERT INTO projects (id, name) VALUES ('00000000-0000-4000-8000-000000000001', 'default');

ALTER TABLE queues
    ADD COLUMN project_id UUID REFERENCES projects(id) ON DELETE CASCADE;

UPDATE queues SET project_id = '00000000-0000-4000-8000-000000000001' WHERE project_id IS NULL;

ALTER TABLE queues ALTER COLUMN project_id SET NOT NULL;

ALTER TABLE queues DROP CONSTRAINT IF EXISTS queues_name_key;
CREATE UNIQUE INDEX idx_queues_project_name ON queues (project_id, name);

ALTER TABLE jobs
    ADD COLUMN project_id UUID REFERENCES projects(id) ON DELETE CASCADE;

UPDATE jobs j SET project_id = q.project_id FROM queues q WHERE q.id = j.queue_id;

ALTER TABLE jobs ALTER COLUMN project_id SET NOT NULL;

CREATE INDEX idx_jobs_project_id ON jobs (project_id);

DROP INDEX IF EXISTS idx_jobs_idempotency_key;
CREATE UNIQUE INDEX idx_jobs_project_idempotency_key
    ON jobs (project_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- +goose Down
DROP INDEX IF EXISTS idx_jobs_project_idempotency_key;
CREATE UNIQUE INDEX idx_jobs_idempotency_key ON jobs (idempotency_key) WHERE idempotency_key IS NOT NULL;

ALTER TABLE jobs DROP COLUMN IF EXISTS project_id;

DROP INDEX IF EXISTS idx_queues_project_name;
ALTER TABLE queues ADD CONSTRAINT queues_name_key UNIQUE (name);
ALTER TABLE queues DROP COLUMN IF EXISTS project_id;

DROP TABLE IF EXISTS api_keys;
DROP TABLE IF EXISTS projects;
