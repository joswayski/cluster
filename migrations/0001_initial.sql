-- Initial schema for `cluster`: Postgres-backed state for 1..N nodes without etcd/Raft.

CREATE TABLE IF NOT EXISTS cluster_state (
    id SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    revision BIGINT NOT NULL DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO cluster_state (id, revision) VALUES (1, 1)
ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS leases (
    name TEXT PRIMARY KEY,
    holder_node_id TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS nodes (
    id TEXT PRIMARY KEY,
    vpc_ip TEXT NOT NULL,
    tailscale_ip TEXT,
    admin_port INT NOT NULL DEFAULT 9443,
    az TEXT NOT NULL DEFAULT 'local',
    status TEXT NOT NULL DEFAULT 'ready', -- 'ready' | 'draining' | 'offline'
    cpu_millicores INT NOT NULL DEFAULT 2000,
    memory_mb INT NOT NULL DEFAULT 4096,
    agent_version TEXT NOT NULL DEFAULT '0.1.0',
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS services (
    name TEXT PRIMARY KEY,
    image TEXT NOT NULL,
    replicas INT NOT NULL DEFAULT 1,
    strategy TEXT NOT NULL DEFAULT 'rolling',       -- 'rolling' | 'blue-green'
    active_slot TEXT NOT NULL DEFAULT 'blue',       -- 'blue' | 'green'
    container_port INT,                             -- NULL for non-HTTP workers (e.g. godis)
    health_path TEXT,                               -- e.g. '/healthz'
    drain_seconds INT NOT NULL DEFAULT 15,
    deploy_timeout_seconds INT NOT NULL DEFAULT 120,
    spread_across_nodes BOOLEAN NOT NULL DEFAULT true,
    cpu_weight INT NOT NULL DEFAULT 100,            -- cgroups v2 weight (no CFS throttling cliffs)
    memory_mb INT NOT NULL DEFAULT 512,
    scratch_mb INT,                                 -- optional per-container local temp mount
    iam_role_arn TEXT,                              -- optional per-app AWS STS role (e.g. SES)
    depends_on JSONB NOT NULL DEFAULT '[]'::jsonb,  -- e.g. ["caper-api"]
    command JSONB NOT NULL DEFAULT '[]'::jsonb,
    env_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    secret_refs JSONB NOT NULL DEFAULT '[]'::jsonb, -- [{env, secret_id, json_key}]
    secrets_digest TEXT NOT NULL DEFAULT '',
    config_hash TEXT NOT NULL DEFAULT '',
    desired_generation BIGINT NOT NULL DEFAULT 1,
    previous_image TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS instances (
    id TEXT PRIMARY KEY,
    service_name TEXT NOT NULL REFERENCES services(name) ON DELETE RESTRICT,
    node_id TEXT NOT NULL REFERENCES nodes(id) ON DELETE RESTRICT,
    slot TEXT NOT NULL DEFAULT 'blue',              -- 'blue' | 'green'
    generation BIGINT NOT NULL,
    image TEXT NOT NULL,
    config_hash TEXT NOT NULL DEFAULT '',
    secrets_digest TEXT NOT NULL DEFAULT '',
    host_port INT,                                  -- ephemeral port bound on node VPC IP
    container_id TEXT,
    status TEXT NOT NULL,                           -- 'starting' | 'healthy' | 'draining' | 'stopped' | 'failed'
    exit_reason TEXT,                               -- 'oom_killed' | 'health_check_failed' | 'image_pull_failed' | 'exit_code' | 'drained'
    exit_code INT,
    log_tail TEXT,
    drain_started_at TIMESTAMPTZ,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_instances_service_status
    ON instances (service_name, status);

CREATE INDEX IF NOT EXISTS idx_instances_node_status
    ON instances (node_id, status);

CREATE TABLE IF NOT EXISTS routes (
    id SERIAL PRIMARY KEY,
    host TEXT NOT NULL,
    path TEXT NOT NULL,
    match_type TEXT NOT NULL DEFAULT 'prefix',      -- 'exact' | 'prefix'
    service_name TEXT NOT NULL REFERENCES services(name) ON DELETE CASCADE,
    blue_weight SMALLINT NOT NULL DEFAULT 100,
    green_weight SMALLINT NOT NULL DEFAULT 0,
    preserve_host BOOLEAN NOT NULL DEFAULT true,
    UNIQUE (host, path, match_type)
);

CREATE TABLE IF NOT EXISTS deployments (
    id BIGSERIAL PRIMARY KEY,
    service_name TEXT NOT NULL REFERENCES services(name) ON DELETE CASCADE,
    from_image TEXT,
    to_image TEXT NOT NULL,
    strategy TEXT NOT NULL,
    target_slot TEXT NOT NULL DEFAULT 'blue',
    generation BIGINT NOT NULL DEFAULT 1,
    status TEXT NOT NULL,                           -- 'in_progress' | 'awaiting_cutover' | 'succeeded' | 'rolled_back' | 'failed'
    failure_reason TEXT,
    failure_log_tail TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_deployments_service_created
    ON deployments (service_name, created_at DESC);

CREATE TABLE IF NOT EXISTS cron_jobs (
    name TEXT PRIMARY KEY,
    schedule TEXT NOT NULL,                         -- standard 5-field cron
    timezone TEXT NOT NULL DEFAULT 'UTC',           -- explicit IANA timezone
    image TEXT NOT NULL,
    command JSONB NOT NULL DEFAULT '[]'::jsonb,
    env_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    secret_refs JSONB NOT NULL DEFAULT '[]'::jsonb,
    iam_role_arn TEXT,
    memory_mb INT NOT NULL DEFAULT 256,
    concurrency_policy TEXT NOT NULL DEFAULT 'forbid', -- 'forbid' | 'allow' | 'replace'
    missed_policy TEXT NOT NULL DEFAULT 'skip',        -- 'skip' | 'run_latest'
    starting_deadline_seconds INT NOT NULL DEFAULT 300,
    start_timeout_seconds INT NOT NULL DEFAULT 60,
    max_runtime_seconds INT NOT NULL DEFAULT 900,
    suspended BOOLEAN NOT NULL DEFAULT false,
    last_scheduled_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS cron_runs (
    id BIGSERIAL PRIMARY KEY,
    cron_job_name TEXT NOT NULL REFERENCES cron_jobs(name) ON DELETE CASCADE,
    scheduled_at TIMESTAMPTZ NOT NULL,
    node_id TEXT NOT NULL REFERENCES nodes(id) ON DELETE RESTRICT,
    container_id TEXT,
    status TEXT NOT NULL,                           -- 'starting' | 'running' | 'succeeded' | 'failed' | 'timed_out'
    exit_code INT,
    log_tail TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    UNIQUE (cron_job_name, scheduled_at)
);

CREATE INDEX IF NOT EXISTS idx_cron_runs_job_started
    ON cron_runs (cron_job_name, started_at DESC);

CREATE TABLE IF NOT EXISTS events (
    id BIGSERIAL PRIMARY KEY,
    kind TEXT NOT NULL,                             -- e.g. 'deploy.started', 'instance.oom', 'secret.synced', 'node.drained'
    service_name TEXT,
    node_id TEXT,
    instance_id TEXT,
    message TEXT NOT NULL,
    metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_events_created
    ON events (created_at DESC);

CREATE INDEX IF NOT EXISTS idx_events_service_created
    ON events (service_name, created_at DESC);
