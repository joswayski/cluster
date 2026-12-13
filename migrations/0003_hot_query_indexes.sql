-- Indexes for the queries every node and the leader run continuously. Additive only:
-- binaries that predate this migration keep working against the same schema.

-- Snapshot load on every revision change: live instances only.
CREATE INDEX IF NOT EXISTS idx_instances_live
    ON instances (service_name, started_at DESC)
    WHERE status IN ('starting', 'healthy', 'draining');

-- Per-service history (leader rollback and crash-loop checks, `cluster inspect`).
CREATE INDEX IF NOT EXISTS idx_instances_service_started
    ON instances (service_name, started_at DESC);

-- Recently ended instances (admin UI) and retention pruning.
CREATE INDEX IF NOT EXISTS idx_instances_ended
    ON instances (updated_at DESC)
    WHERE status IN ('stopped', 'failed');

-- Concurrency-policy checks on every cron tick.
CREATE INDEX IF NOT EXISTS idx_cron_runs_active
    ON cron_runs (cron_job_name)
    WHERE status IN ('starting', 'running');

CREATE INDEX IF NOT EXISTS idx_cron_runs_started
    ON cron_runs (started_at DESC);

CREATE INDEX IF NOT EXISTS idx_deployments_active
    ON deployments (service_name, created_at DESC)
    WHERE status IN ('in_progress', 'awaiting_cutover');

CREATE INDEX IF NOT EXISTS idx_deployments_created
    ON deployments (created_at DESC);
