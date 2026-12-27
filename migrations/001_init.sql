-- FlowState initial schema
-- PostgreSQL is the source of truth; Redis only dispatches.

CREATE EXTENSION IF NOT EXISTS pgcrypto;

CREATE TABLE IF NOT EXISTS api_keys (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revoked_at TIMESTAMPTZ NULL
);

CREATE TABLE IF NOT EXISTS jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    type TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    idempotency_key TEXT NULL UNIQUE,
    status TEXT NOT NULL CHECK (status IN ('pending', 'queued', 'running', 'succeeded', 'failed', 'dead')),
    priority SMALLINT NOT NULL DEFAULT 1 CHECK (priority IN (0, 1, 2)),
    run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    timeout_ms INTEGER NOT NULL DEFAULT 30000 CHECK (timeout_ms >= 100 AND timeout_ms <= 600000),
    max_attempts SMALLINT NOT NULL DEFAULT 3 CHECK (max_attempts >= 1 AND max_attempts <= 20),
    attempt_count SMALLINT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    parent_job_id UUID NULL REFERENCES jobs(id) ON DELETE SET NULL,
    worker_id TEXT NULL,
    lease_expires_at TIMESTAMPTZ NULL,
    enqueued_at TIMESTAMPTZ NULL,
    last_error TEXT NULL,
    result JSONB NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ NULL
);

CREATE TABLE IF NOT EXISTS job_attempts (
    id BIGSERIAL PRIMARY KEY,
    job_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt_number SMALLINT NOT NULL,
    worker_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'timed_out')),
    error TEXT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ NULL
);

CREATE TABLE IF NOT EXISTS workers (
    id TEXT PRIMARY KEY,
    hostname TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('active', 'draining', 'dead')),
    current_job_id UUID NULL REFERENCES jobs(id) ON DELETE SET NULL,
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indexes for hot paths and dashboard queries
CREATE INDEX IF NOT EXISTS idx_jobs_status_priority_run_at
    ON jobs (status, priority DESC, run_at ASC);

CREATE INDEX IF NOT EXISTS idx_jobs_created_at_desc
    ON jobs (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_jobs_parent_job_id
    ON jobs (parent_job_id)
    WHERE parent_job_id IS NOT NULL;

-- Partial index for recovering jobs where PostgreSQL write succeeded but Redis enqueue failed
CREATE INDEX IF NOT EXISTS idx_jobs_needs_enqueue
    ON jobs (status, run_at)
    WHERE status = 'queued' AND enqueued_at IS NULL;

-- Partial index for crash recovery of expired worker leases
CREATE INDEX IF NOT EXISTS idx_jobs_running_lease
    ON jobs (lease_expires_at)
    WHERE status = 'running';

CREATE INDEX IF NOT EXISTS idx_job_attempts_job_id
    ON job_attempts (job_id, attempt_number DESC);
