use crate::manifest::{CronManifest, ServiceManifest};
use crate::model::{
    ClusterEvent, ClusterSnapshot, ConcurrencyPolicy, CronJob, CronRun, CronRunStatus,
    DeployStrategy, Deployment, DeploymentStatus, Instance, InstanceStatus, MatchType,
    MissedPolicy, Node, NodeStatus, Route, SecretRef, Service, ServiceRuntimeSpec, Slot,
    compute_config_hash,
};
use anyhow::{Context, anyhow};
use chrono::{DateTime, Duration, Utc};
use serde_json::Value;
use sqlx::{AssertSqlSafe, Executor, PgPool, Postgres, Row, Transaction, postgres::PgPoolOptions};
use std::collections::BTreeMap;

// Explicit column lists for every row mapper. Through PgBouncer, prepared statements are
// shared by query text, so a `SELECT *` prepared before a migration added a column keeps
// failing with "cached plan must not change result type" until the server connection is
// recycled. Naming the columns keeps each statement's result type fixed across migrations.
macro_rules! service_cols {
    () => {
        "name, image, replicas, strategy, active_slot, container_port, health_path, \
         drain_seconds, deploy_timeout_seconds, spread_across_nodes, cpu_weight, memory_mb, \
         scratch_mb, iam_role_arn, depends_on, command, env_json, secret_refs, secrets_digest, \
         config_hash, desired_generation, previous_image, previous_spec, updated_at"
    };
}
macro_rules! instance_cols {
    () => {
        "id, service_name, node_id, slot, generation, image, config_hash, secrets_digest, \
         host_port, container_id, status, exit_reason, exit_code, log_tail, drain_started_at, \
         started_at, updated_at"
    };
}
macro_rules! route_cols {
    () => {
        "id, host, path, match_type, service_name, blue_weight, green_weight, preserve_host"
    };
}
macro_rules! deployment_cols {
    () => {
        "id, service_name, from_image, to_image, strategy, target_slot, generation, status, \
         failure_reason, failure_log_tail, created_at, finished_at"
    };
}
macro_rules! cron_job_cols {
    () => {
        "name, schedule, timezone, image, command, env_json, secret_refs, iam_role_arn, \
         memory_mb, concurrency_policy, missed_policy, starting_deadline_seconds, \
         start_timeout_seconds, max_runtime_seconds, suspended, last_scheduled_at, updated_at"
    };
}
macro_rules! cron_run_cols {
    () => {
        "id, cron_job_name, scheduled_at, node_id, container_id, status, exit_code, log_tail, \
         started_at, finished_at"
    };
}
macro_rules! event_cols {
    () => {
        "id, kind, service_name, node_id, instance_id, message, metadata, created_at"
    };
}

#[derive(Debug, Clone)]
pub struct Store {
    pool: PgPool,
}

/// Nodes whose heartbeats stopped, from `Store::mark_stale_nodes_offline`.
#[derive(Debug, Clone, Default)]
pub struct StaleNodes {
    /// `ready` nodes this call just marked `offline`.
    pub newly_offline: Vec<String>,
    /// `draining` nodes that went silent while still owning live instances.
    pub lost_while_draining: Vec<String>,
}

impl Store {
    pub async fn connect(database_url: &str) -> anyhow::Result<Self> {
        Self::connect_with_schema(database_url, None).await
    }

    /// Parses a Postgres URL, stripping `sslrootcert=system` (which `libpq` accepts
    /// from PlanetScale URLs but `sqlx` treats as a literal file path).
    fn parse_pg_options(database_url: &str) -> anyhow::Result<sqlx::postgres::PgConnectOptions> {
        use std::str::FromStr;
        let sanitized = database_url
            .replace("?sslrootcert=system&", "?")
            .replace("&sslrootcert=system", "")
            .replace("?sslrootcert=system", "");
        let mut opts = sqlx::postgres::PgConnectOptions::from_str(&sanitized)
            .context("parsing DATABASE_URL")?;
        // `sqlx` also reads `PGSSLROOTCERT` from the environment inside `from_str`;
        // if a caller exported `PGSSLROOTCERT=system` for `psql`, point sqlx at the
        // host's real CA bundle instead of failing with ENOENT on a literal "system" path.
        if std::env::var("PGSSLROOTCERT").is_ok_and(|v| v.eq_ignore_ascii_case("system"))
            && let Some(bundle) = find_system_ca_bundle()
        {
            opts = opts.ssl_root_cert(bundle);
        }
        // Keep sqlx's statement cache on, even through PgBouncer (`6432`): cached statements
        // are named, and PgBouncer (`max_prepared_statements`) carries named statements
        // across transaction-pooled server connections. Without the cache, sqlx prepares
        // an unnamed statement and binds it in a later round trip, which PgBouncer may send
        // to a different server connection ("unnamed prepared statement does not exist").
        Ok(opts)
    }

    /// Ensures the target database referenced by `database_url` exists.
    /// If Postgres rejects the initial connection with `3D000` (database does
    /// not exist), connects to the `postgres` maintenance database using the
    /// same credentials and runs `CREATE DATABASE "<db>"`.
    pub async fn ensure_database_exists(database_url: &str) -> anyhow::Result<bool> {
        let opts = Self::parse_pg_options(database_url)?;
        let Some(target_db) = opts.get_database().map(str::to_string) else {
            return Ok(false);
        };
        if target_db.is_empty() || target_db == "postgres" {
            return Ok(false);
        }

        // Fast path: database already exists and accepts connections.
        match PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(std::time::Duration::from_secs(10))
            .connect_with(opts.clone())
            .await
        {
            Ok(pool) => {
                pool.close().await;
                return Ok(false);
            }
            Err(err) => {
                let msg = err.to_string();
                let missing_db = msg.contains("3D000") || msg.contains("does not exist");
                if !missing_db {
                    return Err(err).context("connecting to cluster Postgres database");
                }
            }
        }

        if !target_db
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            return Err(anyhow!(
                "invalid Postgres database name '{target_db}': use only ASCII letters, digits, underscores, or hyphens"
            ));
        }

        let admin_opts = opts.database("postgres");
        let admin_pool = PgPoolOptions::new()
            .max_connections(1)
            .acquire_timeout(std::time::Duration::from_secs(10))
            .connect_with(admin_opts)
            .await
            .with_context(|| {
                format!(
                    "database '{target_db}' does not exist and connecting to maintenance DB 'postgres' failed"
                )
            })?;

        let create_res = admin_pool
            .execute(AssertSqlSafe(format!("CREATE DATABASE \"{target_db}\"")))
            .await;
        admin_pool.close().await;

        match create_res {
            Ok(_) => Ok(true),
            Err(err) if err.to_string().contains("42P04") || err.to_string().contains("already exists") => {
                Ok(false)
            }
            Err(err) => Err(err).with_context(|| {
                format!(
                    "failed to create database '{target_db}' automatically (create it in PlanetScale or grant CREATEDB)"
                )
            }),
        }
    }

    /// Connects to Postgres and optionally isolates all `cluster` tables and
    /// `_sqlx_migrations` inside a dedicated schema (e.g. `cluster`) so an
    /// existing PlanetScale Postgres database can be shared safely.
    pub async fn connect_with_schema(
        database_url: &str,
        schema: Option<&str>,
    ) -> anyhow::Result<Self> {
        let default_max = std::env::var("CLUSTER_DB_MAX_CONNS")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .filter(|&n| n >= 1)
            .unwrap_or(2);
        Self::connect_with_options(database_url, schema, default_max).await
    }

    pub async fn connect_with_options(
        database_url: &str,
        schema: Option<&str>,
        max_connections: u32,
    ) -> anyhow::Result<Self> {
        let connect_opts = Self::parse_pg_options(database_url)?;
        let schema_name = match schema
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "public")
        {
            Some(name) => {
                if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                    return Err(anyhow!(
                        "invalid Postgres schema name '{name}': use only ASCII letters, digits, and underscores"
                    ));
                }
                Some(name.to_string())
            }
            None => None,
        };

        if let Some(s) = &schema_name
            && connect_opts.get_port() == 6432
        {
            // `SET search_path` runs once per server connection, but PgBouncer hands each
            // transaction to any server connection, so queries would hit the wrong schema.
            return Err(anyhow!(
                "schema '{s}' needs a direct Postgres connection: through PgBouncer (port 6432) \
                 run `ALTER ROLE <user> IN DATABASE <db> SET search_path = \"{s}\"` and use the \
                 default schema, or connect on port 5432"
            ));
        }

        if let Some(ref s) = schema_name {
            let bootstrap = PgPoolOptions::new()
                .max_connections(1)
                .acquire_timeout(std::time::Duration::from_secs(10))
                .connect_with(connect_opts.clone())
                .await
                .context("connecting to cluster Postgres database")?;
            bootstrap
                .execute(AssertSqlSafe(format!(
                    "CREATE SCHEMA IF NOT EXISTS \"{s}\""
                )))
                .await
                .with_context(|| format!("creating schema '{s}'"))?;
            bootstrap.close().await;
        }

        let schema_for_hook = schema_name.clone();
        let mut opts = PgPoolOptions::new()
            .min_connections(0)
            .max_connections(max_connections.max(1))
            .idle_timeout(std::time::Duration::from_secs(30))
            .acquire_timeout(std::time::Duration::from_secs(10));

        if let Some(s) = schema_for_hook {
            opts = opts.after_connect(move |conn, _meta| {
                let stmt = format!("SET search_path TO \"{s}\"");
                Box::pin(async move {
                    conn.execute(AssertSqlSafe(stmt)).await?;
                    Ok(())
                })
            });
        }

        let pool = opts
            .connect_with(connect_opts)
            .await
            .context("connecting to cluster Postgres database")?;
        Ok(Self { pool })
    }

    pub fn from_pool(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn migrate(&self) -> anyhow::Result<()> {
        let mut migrator = sqlx::migrate!("../../migrations");
        // A newer node may already have applied migrations this binary doesn't know. They are
        // additive, so this (older) binary keeps working; refusing would stop it from starting.
        migrator.set_ignore_missing(true);
        migrator
            .run(&self.pool)
            .await
            .context("running cluster database migrations")?;
        Ok(())
    }

    /// Applies migrations newer than the database's, if any. Costs one query when the
    /// schema is current. Through PgBouncer (port 6432) it skips sqlx's session advisory
    /// lock, which transaction pooling can't hold; every migration is additive and
    /// idempotent, so a node that loses a race just re-checks and finds it applied.
    /// Returns whether this call applied anything.
    pub async fn migrate_if_pending(&self) -> anyhow::Result<bool> {
        let mut migrator = sqlx::migrate!("../../migrations");
        let latest = migrator.iter().map(|m| m.version).max().unwrap_or(0);
        if self.applied_migration_version().await >= latest {
            return Ok(false);
        }
        // See `migrate`: never refuse to start because a newer node migrated further.
        migrator.set_ignore_missing(true);
        if self.pool.connect_options().get_port() == 6432 {
            migrator.set_locking(false);
        }
        match migrator.run(&self.pool).await {
            Ok(()) => Ok(true),
            Err(_) if self.applied_migration_version().await >= latest => Ok(false),
            Err(err) => Err(err).context("running cluster database migrations"),
        }
    }

    async fn applied_migration_version(&self) -> i64 {
        sqlx::query_scalar::<_, Option<i64>>(
            "SELECT max(version) FROM _sqlx_migrations WHERE success",
        )
        .fetch_one(&self.pool)
        .await
        .ok()
        .flatten()
        .unwrap_or(0)
    }

    pub async fn get_revision(&self) -> anyhow::Result<i64> {
        let rev: i64 = sqlx::query_scalar("SELECT revision FROM cluster_state WHERE id = 1")
            .fetch_one(&self.pool)
            .await?;
        Ok(rev)
    }

    async fn bump_revision(tx: &mut Transaction<'_, Postgres>) -> anyhow::Result<i64> {
        let rev: i64 = sqlx::query_scalar(
            "UPDATE cluster_state SET revision = revision + 1, updated_at = now() WHERE id = 1 RETURNING revision",
        )
        .fetch_one(&mut **tx)
        .await?;
        Ok(rev)
    }

    /// Closes any deployment still in flight for `service_name` before a newer one
    /// replaces it, so the old row never sits in `in_progress` forever.
    async fn supersede_active_deployments(
        tx: &mut Transaction<'_, Postgres>,
        service_name: &str,
    ) -> anyhow::Result<()> {
        sqlx::query(
            r#"
            UPDATE deployments
            SET status = 'failed',
                failure_reason = COALESCE(failure_reason, 'superseded by a newer deployment'),
                finished_at = now()
            WHERE service_name = $1 AND status IN ('in_progress', 'awaiting_cutover')
            "#,
        )
        .bind(service_name)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    /// Whether a blue-green deployment is still waiting to be promoted onto an inactive
    /// slot. Its config never served traffic, so a deployment replacing it must keep the
    /// live slot's config as the rollback target instead of recording the unpromoted one.
    async fn has_unpromoted_blue_green(
        tx: &mut Transaction<'_, Postgres>,
        service_name: &str,
        active_slot: Slot,
    ) -> anyhow::Result<bool> {
        Ok(sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM deployments
                WHERE service_name = $1
                  AND status IN ('in_progress', 'awaiting_cutover')
                  AND strategy = 'blue-green'
                  AND target_slot <> $2
            )
            "#,
        )
        .bind(service_name)
        .bind(active_slot.as_str())
        .fetch_one(&mut **tx)
        .await?)
    }

    /// Atomically acquires or renews a short-lived lease row (e.g. `leader`).
    /// Uses Postgres' own `now()` clock so node clock skew can never cause split-brain.
    /// Works identically with 1, 2, or N nodes without Raft quorum.
    pub async fn try_acquire_lease(
        &self,
        lease_name: &str,
        node_id: &str,
        ttl: Duration,
    ) -> anyhow::Result<bool> {
        // Followers only read: a lease another node validly holds needs no row lock or WAL
        // write, so idle followers stop writing to Postgres every second.
        let held_by_other: Option<bool> = sqlx::query_scalar(
            "SELECT holder_node_id <> $2 AND expires_at >= now() FROM leases WHERE name = $1",
        )
        .bind(lease_name)
        .bind(node_id)
        .fetch_optional(&self.pool)
        .await?;
        if held_by_other == Some(true) {
            return Ok(false);
        }
        let ttl_ms = ttl.num_milliseconds().max(1);
        let row = sqlx::query(
            r#"
            INSERT INTO leases (name, holder_node_id, expires_at)
            VALUES ($1, $2, now() + ($3::bigint * interval '1 millisecond'))
            ON CONFLICT (name) DO UPDATE
            SET holder_node_id = EXCLUDED.holder_node_id,
                expires_at = now() + ($3::bigint * interval '1 millisecond')
            WHERE leases.holder_node_id = $2
               OR leases.expires_at < now()
            RETURNING holder_node_id
            "#,
        )
        .bind(lease_name)
        .bind(node_id)
        .bind(ttl_ms)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.is_some())
    }

    pub async fn lease_holder(&self, lease_name: &str) -> anyhow::Result<Option<String>> {
        let holder: Option<String> = sqlx::query_scalar(
            "SELECT holder_node_id FROM leases WHERE name = $1 AND expires_at >= now()",
        )
        .bind(lease_name)
        .fetch_optional(&self.pool)
        .await?;
        Ok(holder)
    }

    /// Gives up a lease this node holds (e.g. on clean shutdown) so a peer can take
    /// over on its next tick instead of waiting for the TTL to expire.
    pub async fn release_lease(&self, lease_name: &str, node_id: &str) -> anyhow::Result<bool> {
        let res = sqlx::query("DELETE FROM leases WHERE name = $1 AND holder_node_id = $2")
            .bind(lease_name)
            .bind(node_id)
            .execute(&self.pool)
            .await?;
        Ok(res.rows_affected() > 0)
    }

    // ---- Nodes ----

    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_node(
        &self,
        id: &str,
        vpc_ip: &str,
        tailscale_ip: Option<&str>,
        admin_port: i32,
        az: &str,
        cpu_millicores: i32,
        memory_mb: i32,
        agent_version: &str,
    ) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            r#"
            INSERT INTO nodes (id, vpc_ip, tailscale_ip, admin_port, az, status, cpu_millicores, memory_mb, agent_version, last_heartbeat_at)
            VALUES ($1, $2, $3, $4, $5, 'ready', $6, $7, $8, now())
            ON CONFLICT (id) DO UPDATE SET
                vpc_ip = EXCLUDED.vpc_ip,
                tailscale_ip = COALESCE(EXCLUDED.tailscale_ip, nodes.tailscale_ip),
                admin_port = EXCLUDED.admin_port,
                az = EXCLUDED.az,
                cpu_millicores = EXCLUDED.cpu_millicores,
                memory_mb = EXCLUDED.memory_mb,
                agent_version = EXCLUDED.agent_version,
                status = CASE WHEN nodes.status = 'draining' THEN 'draining' ELSE 'ready' END,
                last_heartbeat_at = now()
            "#,
        )
        .bind(id)
        .bind(vpc_ip)
        .bind(tailscale_ip)
        .bind(admin_port)
        .bind(az)
        .bind(cpu_millicores)
        .bind(memory_mb)
        .bind(agent_version)
        .execute(&mut *tx)
        .await?;
        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn heartbeat_node(&self, id: &str) -> anyhow::Result<()> {
        let prev_status: Option<String> = sqlx::query_scalar(
            r#"
            WITH prev AS (
                SELECT status FROM nodes WHERE id = $1
            ), upd AS (
                UPDATE nodes
                SET last_heartbeat_at = now(),
                    status = CASE WHEN status = 'offline' THEN 'ready' ELSE status END
                WHERE id = $1
            )
            SELECT status FROM prev
            "#,
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        if prev_status.as_deref() == Some("offline") {
            let mut tx = self.pool.begin().await?;
            Self::bump_revision(&mut tx).await?;
            tx.commit().await?;
        }
        Ok(())
    }

    /// Marks `ready` nodes that missed heartbeats as `offline` and returns them, plus
    /// any `draining` node that stopped heartbeating while it still has live instances
    /// (it keeps its `draining` status, but its instances must be replaced elsewhere).
    pub async fn mark_stale_nodes_offline(
        &self,
        stale_after: Duration,
    ) -> anyhow::Result<StaleNodes> {
        let stale_ms = stale_after.num_milliseconds().max(1);
        let mut tx = self.pool.begin().await?;
        let rows = sqlx::query(
            "UPDATE nodes SET status = 'offline' WHERE status = 'ready' AND last_heartbeat_at < now() - ($1::bigint * interval '1 millisecond') RETURNING id",
        )
        .bind(stale_ms)
        .fetch_all(&mut *tx)
        .await?;
        let newly_offline: Vec<String> = rows.into_iter().map(|r| r.get("id")).collect();
        if !newly_offline.is_empty() {
            Self::bump_revision(&mut tx).await?;
        }
        let lost_while_draining: Vec<String> = sqlx::query_scalar(
            r#"
            SELECT n.id FROM nodes n
            WHERE n.status = 'draining'
              AND n.last_heartbeat_at < now() - ($1::bigint * interval '1 millisecond')
              AND EXISTS (
                  SELECT 1 FROM instances i
                  WHERE i.node_id = n.id AND i.status IN ('starting', 'healthy', 'draining')
              )
            "#,
        )
        .bind(stale_ms)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(StaleNodes {
            newly_offline,
            lost_while_draining,
        })
    }

    pub async fn set_node_status(&self, id: &str, status: NodeStatus) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin().await?;
        let res = sqlx::query("UPDATE nodes SET status = $2 WHERE id = $1")
            .bind(id)
            .bind(status.as_str())
            .execute(&mut *tx)
            .await?;
        if res.rows_affected() > 0 {
            Self::bump_revision(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn remove_node(&self, id: &str) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        // Lock the node row first: it blocks the foreign-key lock a concurrent leader
        // `insert_instance` needs, so no instance can be scheduled between check and delete.
        sqlx::query("SELECT 1 FROM nodes WHERE id = $1 FOR UPDATE")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| anyhow!("node '{id}' not found"))?;
        let active: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM instances WHERE node_id = $1 AND status IN ('starting', 'healthy', 'draining')",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await?;
        if active > 0 {
            return Err(anyhow!(
                "node '{id}' still has {active} live instance(s); drain it first"
            ));
        }
        sqlx::query("DELETE FROM instances WHERE node_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM cron_runs WHERE node_id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        let res = sqlx::query("DELETE FROM nodes WHERE id = $1")
            .bind(id)
            .execute(&mut *tx)
            .await?;
        if res.rows_affected() == 0 {
            return Err(anyhow!("node '{id}' not found"));
        }
        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_nodes(&self) -> anyhow::Result<Vec<Node>> {
        let rows = sqlx::query(
            "SELECT id, vpc_ip, tailscale_ip, admin_port, az, status, cpu_millicores, memory_mb, agent_version, last_heartbeat_at FROM nodes ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(row_to_node).collect()
    }

    // ---- Services & Routes ----

    pub async fn apply_service(
        &self,
        name: &str,
        spec: &ServiceManifest,
    ) -> anyhow::Result<(Service, bool)> {
        let mut tx = self.pool.begin().await?;
        // Lock the row so concurrent applies/deploys/secret syncs serialize instead of
        // computing the next generation from the same stale read.
        let existing = sqlx::query(concat!(
            "SELECT ",
            service_cols!(),
            " FROM services WHERE name = $1 FOR UPDATE"
        ))
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?
        .map(row_to_service)
        .transpose()?;

        let (prev_image, secrets_digest, prev_hash, prev_gen, active_slot) = match &existing {
            Some(svc) => (
                Some(svc.image.clone()),
                // A digest of different secret refs is meaningless for the new refs: clear it so
                // the next secrets sync records a baseline instead of starting a second rollout.
                if svc.secret_refs == spec.secrets {
                    svc.secrets_digest.clone()
                } else {
                    String::new()
                },
                svc.config_hash.clone(),
                svc.desired_generation,
                svc.active_slot,
            ),
            None => (None, String::new(), String::new(), 0, Slot::Blue),
        };

        let config_hash = compute_config_hash(
            &spec.image,
            spec.port,
            &spec.command,
            &spec.env,
            &spec.secrets,
            &secrets_digest,
            spec.iam_role_arn.as_deref(),
            spec.memory_mb,
            spec.cpu_weight,
            spec.scratch_mb,
        );

        let changed = prev_hash != config_hash;
        let next_gen = if prev_gen == 0 {
            1
        } else if changed {
            prev_gen + 1
        } else {
            prev_gen
        };

        // `None` keeps the stored rollback target (see the COALESCE below).
        let record_previous =
            changed && !Self::has_unpromoted_blue_green(&mut tx, name, active_slot).await?;
        let previous_image = if record_previous {
            prev_image.clone()
        } else {
            None
        };
        let previous_spec = match &existing {
            Some(svc) if record_previous => Some(serde_json::to_value(svc.runtime_spec())?),
            _ => None,
        };

        sqlx::query(
            r#"
            INSERT INTO services (
                name, image, replicas, strategy, active_slot, container_port, health_path,
                drain_seconds, deploy_timeout_seconds, spread_across_nodes, cpu_weight,
                memory_mb, scratch_mb, iam_role_arn, depends_on, command, env_json,
                secret_refs, secrets_digest, config_hash, desired_generation, previous_image,
                previous_spec, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7,
                $8, $9, $10, $11,
                $12, $13, $14, $15, $16, $17,
                $18, $19, $20, $21, $22, $23, now()
            )
            ON CONFLICT (name) DO UPDATE SET
                image = EXCLUDED.image,
                replicas = EXCLUDED.replicas,
                strategy = EXCLUDED.strategy,
                container_port = EXCLUDED.container_port,
                health_path = EXCLUDED.health_path,
                drain_seconds = EXCLUDED.drain_seconds,
                deploy_timeout_seconds = EXCLUDED.deploy_timeout_seconds,
                spread_across_nodes = EXCLUDED.spread_across_nodes,
                cpu_weight = EXCLUDED.cpu_weight,
                memory_mb = EXCLUDED.memory_mb,
                scratch_mb = EXCLUDED.scratch_mb,
                iam_role_arn = EXCLUDED.iam_role_arn,
                depends_on = EXCLUDED.depends_on,
                command = EXCLUDED.command,
                env_json = EXCLUDED.env_json,
                secret_refs = EXCLUDED.secret_refs,
                secrets_digest = EXCLUDED.secrets_digest,
                config_hash = EXCLUDED.config_hash,
                desired_generation = EXCLUDED.desired_generation,
                previous_image = COALESCE(EXCLUDED.previous_image, services.previous_image),
                previous_spec = COALESCE(EXCLUDED.previous_spec, services.previous_spec),
                updated_at = now()
            "#,
        )
        .bind(name)
        .bind(&spec.image)
        .bind(spec.replicas)
        .bind(spec.strategy.as_str())
        .bind(active_slot.as_str())
        .bind(spec.port)
        .bind(&spec.health_path)
        .bind(spec.drain_seconds)
        .bind(spec.deploy_timeout_seconds)
        .bind(spec.spread_across_nodes)
        .bind(spec.cpu_weight)
        .bind(spec.memory_mb)
        .bind(spec.scratch_mb)
        .bind(&spec.iam_role_arn)
        .bind(serde_json::to_value(&spec.depends_on)?)
        .bind(serde_json::to_value(&spec.command)?)
        .bind(serde_json::to_value(&spec.env)?)
        .bind(serde_json::to_value(&spec.secrets)?)
        .bind(&secrets_digest)
        .bind(&config_hash)
        .bind(next_gen)
        .bind(&previous_image)
        .bind(&previous_spec)
        .execute(&mut *tx)
        .await?;

        // Sync routes while preserving current blue/green weights (such as a canary split
        // set by `cluster rollout --weight-green`) if routes exist.
        let current_weights: Option<(i16, i16)> = sqlx::query_as(
            "SELECT blue_weight, green_weight FROM routes WHERE service_name = $1 ORDER BY id LIMIT 1",
        )
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?;
        let (blue_w, green_w) = current_weights.unwrap_or(match active_slot {
            Slot::Blue => (100, 0),
            Slot::Green => (0, 100),
        });
        sqlx::query("DELETE FROM routes WHERE service_name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await?;
        for r in &spec.routes {
            // The previous owner is read from the statement's snapshot, before the upsert.
            let previous_owner: Option<String> = sqlx::query_scalar(
                r#"
                INSERT INTO routes (host, path, match_type, service_name, blue_weight, green_weight, preserve_host)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (host, path, match_type) DO UPDATE SET
                    service_name = EXCLUDED.service_name,
                    blue_weight = EXCLUDED.blue_weight,
                    green_weight = EXCLUDED.green_weight,
                    preserve_host = EXCLUDED.preserve_host
                RETURNING (SELECT service_name FROM routes WHERE host = $1 AND path = $2 AND match_type = $3)
                "#,
            )
            .bind(&r.host)
            .bind(&r.path)
            .bind(r.match_type.as_str())
            .bind(name)
            .bind(blue_w)
            .bind(green_w)
            .bind(r.preserve_host)
            .fetch_one(&mut *tx)
            .await?;
            // Moving a route between services is allowed (a manifest can rehome it, and a
            // retired service's routes must be claimable), but it is never silent.
            if let Some(owner) = previous_owner.filter(|o| o != name) {
                sqlx::query(
                    "INSERT INTO events (kind, service_name, message, metadata) VALUES ('route.moved', $1, $2, $3)",
                )
                .bind(name)
                .bind(format!(
                    "Route {}{} ({}) moved from '{owner}' to '{name}'",
                    r.host,
                    r.path,
                    r.match_type.as_str()
                ))
                .bind(serde_json::json!({ "host": r.host, "path": r.path, "from": owner }))
                .execute(&mut *tx)
                .await?;
            }
        }

        if changed {
            let target_slot = match spec.strategy {
                DeployStrategy::Rolling => active_slot,
                DeployStrategy::BlueGreen => {
                    if prev_gen == 0 {
                        active_slot
                    } else {
                        active_slot.other()
                    }
                }
            };
            Self::supersede_active_deployments(&mut tx, name).await?;
            sqlx::query(
                r#"
                INSERT INTO deployments (service_name, from_image, to_image, strategy, target_slot, generation, status)
                VALUES ($1, $2, $3, $4, $5, $6, 'in_progress')
                "#,
            )
            .bind(name)
            .bind(&prev_image)
            .bind(&spec.image)
            .bind(spec.strategy.as_str())
            .bind(target_slot.as_str())
            .bind(next_gen)
            .execute(&mut *tx)
            .await?;
        }

        Self::bump_revision(&mut tx).await?;
        let svc_row = sqlx::query(concat!(
            "SELECT ",
            service_cols!(),
            " FROM services WHERE name = $1"
        ))
        .bind(name)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok((row_to_service(svc_row)?, changed))
    }

    pub async fn get_service(&self, name: &str) -> anyhow::Result<Option<Service>> {
        let row = sqlx::query(concat!(
            "SELECT ",
            service_cols!(),
            " FROM services WHERE name = $1"
        ))
        .bind(name)
        .fetch_optional(&self.pool)
        .await?;
        row.map(row_to_service).transpose()
    }

    pub async fn list_services(&self) -> anyhow::Result<Vec<Service>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            service_cols!(),
            " FROM services ORDER BY name"
        ))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(row_to_service).collect()
    }

    pub async fn deploy_service_image(
        &self,
        name: &str,
        image: &str,
        strategy_override: Option<DeployStrategy>,
    ) -> anyhow::Result<Deployment> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(concat!(
            "SELECT ",
            service_cols!(),
            " FROM services WHERE name = $1 FOR UPDATE"
        ))
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| anyhow!("service '{name}' not found"))?;
        let svc = row_to_service(row)?;
        let strategy = strategy_override.unwrap_or(svc.strategy);
        let next_gen = svc.desired_generation + 1;
        let target_slot = match strategy {
            DeployStrategy::Rolling => svc.active_slot,
            DeployStrategy::BlueGreen => svc.active_slot.other(),
        };
        let new_hash = compute_config_hash(
            image,
            svc.container_port,
            &svc.command,
            &svc.env,
            &svc.secret_refs,
            &svc.secrets_digest,
            svc.iam_role_arn.as_deref(),
            svc.memory_mb,
            svc.cpu_weight,
            svc.scratch_mb,
        );
        let keep_previous = Self::has_unpromoted_blue_green(&mut tx, name, svc.active_slot).await?;

        sqlx::query(
            r#"
            UPDATE services
            SET previous_image = CASE WHEN $7 THEN previous_image ELSE image END,
                previous_spec = CASE WHEN $7 THEN previous_spec ELSE $6 END,
                image = $2,
                strategy = $3,
                config_hash = $4,
                desired_generation = $5,
                updated_at = now()
            WHERE name = $1
            "#,
        )
        .bind(name)
        .bind(image)
        .bind(strategy.as_str())
        .bind(&new_hash)
        .bind(next_gen)
        .bind(serde_json::to_value(svc.runtime_spec())?)
        .bind(keep_previous)
        .execute(&mut *tx)
        .await?;

        Self::supersede_active_deployments(&mut tx, name).await?;
        let dep_row = sqlx::query(
            concat!(r#"
            INSERT INTO deployments (service_name, from_image, to_image, strategy, target_slot, generation, status)
            VALUES ($1, $2, $3, $4, $5, $6, 'in_progress')
            RETURNING "#, deployment_cols!(), r#"
            "#),
        )
        .bind(name)
        .bind(&svc.image)
        .bind(image)
        .bind(strategy.as_str())
        .bind(target_slot.as_str())
        .bind(next_gen)
        .fetch_one(&mut *tx)
        .await?;

        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        row_to_deployment(dep_row)
    }

    pub async fn restart_service(&self, name: &str) -> anyhow::Result<i64> {
        let mut tx = self.pool.begin().await?;
        let next_gen: Option<i64> = sqlx::query_scalar(
            "UPDATE services SET desired_generation = desired_generation + 1, updated_at = now() WHERE name = $1 RETURNING desired_generation",
        )
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?;
        let next_gen = next_gen.ok_or_else(|| anyhow!("service '{name}' not found"))?;
        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(next_gen)
    }

    pub async fn scale_service(&self, name: &str, replicas: i32) -> anyhow::Result<()> {
        if replicas < 0 {
            return Err(anyhow!("replicas cannot be negative"));
        }
        let mut tx = self.pool.begin().await?;
        let res =
            sqlx::query("UPDATE services SET replicas = $2, updated_at = now() WHERE name = $1")
                .bind(name)
                .bind(replicas)
                .execute(&mut *tx)
                .await?;
        if res.rows_affected() == 0 {
            return Err(anyhow!("service '{name}' not found"));
        }
        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn update_service_secrets_digest(
        &self,
        name: &str,
        new_secrets_digest: &str,
    ) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(concat!(
            "SELECT ",
            service_cols!(),
            " FROM services WHERE name = $1 FOR UPDATE"
        ))
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            return Ok(false);
        };
        let svc = row_to_service(row)?;
        if svc.secrets_digest == new_secrets_digest {
            return Ok(false);
        }
        let new_hash = compute_config_hash(
            &svc.image,
            svc.container_port,
            &svc.command,
            &svc.env,
            &svc.secret_refs,
            new_secrets_digest,
            svc.iam_role_arn.as_deref(),
            svc.memory_mb,
            svc.cpu_weight,
            svc.scratch_mb,
        );
        if svc.secrets_digest.is_empty() {
            // Initial baseline sync after first `cluster apply`: record the digest and
            // backfill any live instances of the current generation that already booted
            // with these live secrets so we don't trigger a redundant rollout.
            sqlx::query(
                "UPDATE services SET secrets_digest = $2, config_hash = $3, updated_at = now() WHERE name = $1",
            )
            .bind(name)
            .bind(new_secrets_digest)
            .bind(&new_hash)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE instances SET secrets_digest = $2, config_hash = $3, updated_at = now()
                 WHERE service_name = $1
                   AND generation = $4
                   AND secrets_digest = ''
                   AND status IN ('starting', 'healthy')",
            )
            .bind(name)
            .bind(new_secrets_digest)
            .bind(&new_hash)
            .bind(svc.desired_generation)
            .execute(&mut *tx)
            .await?;
            Self::bump_revision(&mut tx).await?;
            tx.commit().await?;
            return Ok(false);
        }
        let next_gen = svc.desired_generation + 1;
        sqlx::query(
            "UPDATE services SET secrets_digest = $2, config_hash = $3, desired_generation = $4, updated_at = now() WHERE name = $1",
        )
        .bind(name)
        .bind(new_secrets_digest)
        .bind(&new_hash)
        .bind(next_gen)
        .execute(&mut *tx)
        .await?;
        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Atomically switches traffic to the slot of the blue-green deployment that is
    /// awaiting cutover. Refuses when nothing is awaiting cutover, so promoting early or
    /// twice can never send all traffic to a slot without healthy instances.
    pub async fn promote_blue_green(&self, name: &str) -> anyhow::Result<Slot> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT 1 FROM services WHERE name = $1 FOR UPDATE")
            .bind(name)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| anyhow!("service '{name}' not found"))?;
        let dep = sqlx::query(
            "SELECT id, target_slot FROM deployments WHERE service_name = $1 AND status = 'awaiting_cutover' ORDER BY created_at DESC LIMIT 1 FOR UPDATE",
        )
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            anyhow!(
                "service '{name}' has no blue-green deployment awaiting cutover; wait until its new slot is healthy"
            )
        })?;
        let dep_id: i64 = dep.get("id");
        let target: String = dep.get("target_slot");
        let next = Slot::parse(&target).ok_or_else(|| anyhow!("invalid slot '{target}'"))?;
        // Flipping traffic to a slot with no healthy instances would 503 every request
        // until replacements boot, so refuse it.
        let healthy_in_next: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM instances WHERE service_name = $1 AND slot = $2 AND status = 'healthy'",
        )
        .bind(name)
        .bind(next.as_str())
        .fetch_one(&mut *tx)
        .await?;
        if healthy_in_next == 0 {
            return Err(anyhow!(
                "service '{name}' has no healthy instances in slot '{}' to promote",
                next.as_str()
            ));
        }
        let (blue_w, green_w): (i16, i16) = match next {
            Slot::Blue => (100, 0),
            Slot::Green => (0, 100),
        };
        sqlx::query("UPDATE services SET active_slot = $2, updated_at = now() WHERE name = $1")
            .bind(name)
            .bind(next.as_str())
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE routes SET blue_weight = $2, green_weight = $3 WHERE service_name = $1",
        )
        .bind(name)
        .bind(blue_w)
        .bind(green_w)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE deployments SET status = 'succeeded', finished_at = now() WHERE id = $1",
        )
        .bind(dep_id)
        .execute(&mut *tx)
        .await?;
        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(next)
    }

    pub async fn rollback_service(
        &self,
        name: &str,
        reason: Option<&str>,
        log_tail: Option<&str>,
    ) -> anyhow::Result<String> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(concat!(
            "SELECT ",
            service_cols!(),
            " FROM services WHERE name = $1 FOR UPDATE"
        ))
        .bind(name)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| anyhow!("service '{name}' not found"))?;
        let previous_spec: Option<Value> = row.try_get("previous_spec").unwrap_or(None);
        let svc = row_to_service(row)?;
        // Restore the whole runtime config the service had before its last change. Rows
        // written before `previous_spec` existed only know the previous image.
        let target = match previous_spec {
            Some(v) => {
                serde_json::from_value::<ServiceRuntimeSpec>(v).context("decoding previous_spec")?
            }
            None => ServiceRuntimeSpec {
                image: svc.previous_image.clone().ok_or_else(|| {
                    anyhow!("service '{name}' has no previous image to roll back to")
                })?,
                ..svc.runtime_spec()
            },
        };
        let prev = target.image.clone();
        let new_hash = target.config_hash(&svc.secrets_digest);
        let next_gen = svc.desired_generation + 1;

        sqlx::query(
            r#"
            UPDATE services
            SET image = $2,
                config_hash = $3,
                desired_generation = $4,
                container_port = $5,
                command = $6,
                env_json = $7,
                secret_refs = $8,
                iam_role_arn = $9,
                memory_mb = $10,
                cpu_weight = $11,
                scratch_mb = $12,
                updated_at = now()
            WHERE name = $1
            "#,
        )
        .bind(name)
        .bind(&prev)
        .bind(&new_hash)
        .bind(next_gen)
        .bind(target.container_port)
        .bind(serde_json::to_value(&target.command)?)
        .bind(serde_json::to_value(&target.env)?)
        .bind(serde_json::to_value(&target.secret_refs)?)
        .bind(&target.iam_role_arn)
        .bind(target.memory_mb)
        .bind(target.cpu_weight)
        .bind(target.scratch_mb)
        .execute(&mut *tx)
        .await?;

        // Instances still running the exact configuration we are rolling back to (the
        // untouched old replicas of a half-finished rolling deploy, or the active slot of a
        // blue-green deploy) already satisfy the new generation: adopt them instead of
        // restarting every replica of a service that is already serving the old image.
        sqlx::query(
            r#"
            UPDATE instances
            SET generation = $2, updated_at = now()
            WHERE service_name = $1
              AND config_hash = $3
              AND slot = $4
              AND status IN ('starting', 'healthy')
            "#,
        )
        .bind(name)
        .bind(next_gen)
        .bind(&new_hash)
        .bind(svc.active_slot.as_str())
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            UPDATE deployments
            SET status = 'rolled_back',
                failure_reason = COALESCE($2, failure_reason),
                failure_log_tail = COALESCE($3, failure_log_tail),
                finished_at = now()
            WHERE service_name = $1 AND status IN ('in_progress', 'awaiting_cutover')
            "#,
        )
        .bind(name)
        .bind(reason)
        .bind(log_tail)
        .execute(&mut *tx)
        .await?;

        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(prev)
    }

    pub async fn set_route_weights(
        &self,
        service_name: &str,
        blue_weight: i16,
        green_weight: i16,
    ) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        let res = sqlx::query(
            "UPDATE routes SET blue_weight = $2, green_weight = $3 WHERE service_name = $1",
        )
        .bind(service_name)
        .bind(blue_weight)
        .bind(green_weight)
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() == 0 {
            return Err(anyhow!(
                "service '{service_name}' has no routes to split; add routes in the manifest first"
            ));
        }
        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_routes(&self) -> anyhow::Result<Vec<Route>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            route_cols!(),
            " FROM routes ORDER BY host, path"
        ))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(row_to_route).collect()
    }

    // ---- Instances ----

    pub async fn insert_instance(&self, inst: &Instance) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            r#"
            INSERT INTO instances (
                id, service_name, node_id, slot, generation, image, config_hash,
                secrets_digest, host_port, container_id, status, started_at, updated_at
            ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, now(), now())
            "#,
        )
        .bind(&inst.id)
        .bind(&inst.service_name)
        .bind(&inst.node_id)
        .bind(inst.slot.as_str())
        .bind(inst.generation)
        .bind(&inst.image)
        .bind(&inst.config_hash)
        .bind(&inst.secrets_digest)
        .bind(inst.host_port)
        .bind(&inst.container_id)
        .bind(inst.status.as_str())
        .execute(&mut *tx)
        .await?;
        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Records a `starting` instance's container and moves it to `status` (`starting` or
    /// `healthy`). Only applies while the instance is still `starting`, so a node acting on
    /// a stale snapshot can never resurrect an instance the leader already started draining
    /// or marked failed. Returns whether the row changed.
    pub async fn update_instance_running(
        &self,
        id: &str,
        container_id: &str,
        host_port: Option<i32>,
        status: InstanceStatus,
    ) -> anyhow::Result<bool> {
        let mut tx = self.pool.begin().await?;
        let res = sqlx::query(
            "UPDATE instances SET container_id = $2, host_port = COALESCE($3, host_port), status = $4, updated_at = now() WHERE id = $1 AND status = 'starting'",
        )
        .bind(id)
        .bind(container_id)
        .bind(host_port)
        .bind(status.as_str())
        .execute(&mut *tx)
        .await?;
        let changed = res.rows_affected() > 0;
        if changed {
            Self::bump_revision(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(changed)
    }

    pub async fn start_instance_drain(&self, id: &str) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        let res = sqlx::query(
            "UPDATE instances SET status = 'draining', drain_started_at = COALESCE(drain_started_at, now()), updated_at = now() WHERE id = $1 AND status IN ('starting', 'healthy')",
        )
        .bind(id)
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() > 0 {
            Self::bump_revision(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Moves a live instance to its final `stopped`/`failed` state. Ended instances are
    /// left untouched so their first recorded exit reason and log tail survive.
    pub async fn finish_instance(
        &self,
        id: &str,
        status: InstanceStatus,
        exit_reason: Option<&str>,
        exit_code: Option<i32>,
        log_tail: Option<&str>,
    ) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        let res = sqlx::query(
            r#"
            UPDATE instances
            SET status = $2,
                exit_reason = $3,
                exit_code = $4,
                log_tail = $5,
                updated_at = now()
            WHERE id = $1 AND status IN ('starting', 'healthy', 'draining')
            "#,
        )
        .bind(id)
        .bind(status.as_str())
        .bind(exit_reason)
        .bind(exit_code)
        .bind(log_tail)
        .execute(&mut *tx)
        .await?;
        if res.rows_affected() > 0 {
            Self::bump_revision(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(())
    }

    /// Counts failed instances of one service generation within `window` and returns the
    /// count with the seconds since the latest failure (both from the Postgres clock).
    /// Failures caused by losing a node are not the workload's fault and are excluded.
    pub async fn recent_instance_failures(
        &self,
        service_name: &str,
        generation: i64,
        window: Duration,
    ) -> anyhow::Result<(i64, Option<f64>)> {
        let row = sqlx::query(
            r#"
            SELECT count(*) AS failures,
                   EXTRACT(EPOCH FROM now() - max(updated_at))::float8 AS since_last
            FROM instances
            WHERE service_name = $1
              AND generation = $2
              AND status = 'failed'
              AND exit_reason IS DISTINCT FROM 'node_offline'
              AND updated_at > now() - ($3::bigint * interval '1 millisecond')
            "#,
        )
        .bind(service_name)
        .bind(generation)
        .bind(window.num_milliseconds().max(1))
        .fetch_one(&self.pool)
        .await?;
        Ok((row.get("failures"), row.get("since_last")))
    }

    /// The earliest instance of `generation` that failed for a reason the new config can be
    /// blamed for (losing a node never counts), or `None` if it has not failed.
    pub async fn first_generation_failure(
        &self,
        service_name: &str,
        generation: i64,
    ) -> anyhow::Result<Option<Instance>> {
        let row = sqlx::query(concat!(
            r#"
            SELECT "#,
            instance_cols!(),
            r#" FROM instances
            WHERE service_name = $1
              AND generation = $2
              AND status = 'failed'
              AND exit_reason IS DISTINCT FROM 'node_offline'
            ORDER BY updated_at
            LIMIT 1
            "#
        ))
        .bind(service_name)
        .bind(generation)
        .fetch_optional(&self.pool)
        .await?;
        row.map(row_to_instance).transpose()
    }

    pub async fn list_instances(
        &self,
        service_name: Option<&str>,
        live_only: bool,
    ) -> anyhow::Result<Vec<Instance>> {
        let rows = match (service_name, live_only) {
            (Some(svc), true) => {
                sqlx::query(concat!("SELECT ", instance_cols!(), " FROM instances WHERE service_name = $1 AND status IN ('starting', 'healthy', 'draining') ORDER BY started_at DESC"))
                    .bind(svc)
                    .fetch_all(&self.pool)
                    .await?
            }
            (Some(svc), false) => {
                sqlx::query(concat!("SELECT ", instance_cols!(), " FROM instances WHERE service_name = $1 ORDER BY started_at DESC LIMIT 50"))
                    .bind(svc)
                    .fetch_all(&self.pool)
                    .await?
            }
            (None, true) => {
                sqlx::query(concat!("SELECT ", instance_cols!(), " FROM instances WHERE status IN ('starting', 'healthy', 'draining') ORDER BY service_name, started_at DESC"))
                    .fetch_all(&self.pool)
                    .await?
            }
            (None, false) => {
                sqlx::query(concat!("SELECT ", instance_cols!(), " FROM instances ORDER BY started_at DESC LIMIT 200"))
                    .fetch_all(&self.pool)
                    .await?
            }
        };
        rows.into_iter().map(row_to_instance).collect()
    }

    // ---- Deployments ----

    pub async fn list_deployments(
        &self,
        service_name: &str,
        limit: i64,
    ) -> anyhow::Result<Vec<Deployment>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            deployment_cols!(),
            " FROM deployments WHERE service_name = $1 ORDER BY created_at DESC LIMIT $2"
        ))
        .bind(service_name)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(row_to_deployment).collect()
    }

    pub async fn active_deployment(
        &self,
        service_name: &str,
    ) -> anyhow::Result<Option<Deployment>> {
        let row = sqlx::query(
            concat!("SELECT ", deployment_cols!(), " FROM deployments WHERE service_name = $1 AND status IN ('in_progress', 'awaiting_cutover') ORDER BY created_at DESC LIMIT 1"),
        )
        .bind(service_name)
        .fetch_optional(&self.pool)
        .await?;
        row.map(row_to_deployment).transpose()
    }

    /// Fetches the latest active deployment for every service in a single Postgres query.
    pub async fn list_active_deployments(
        &self,
    ) -> anyhow::Result<std::collections::HashMap<String, Deployment>> {
        let rows = sqlx::query(
            r#"
            SELECT DISTINCT ON (service_name) *
            FROM deployments
            WHERE status IN ('in_progress', 'awaiting_cutover')
            ORDER BY service_name, created_at DESC
            "#,
        )
        .fetch_all(&self.pool)
        .await?;
        let mut map = std::collections::HashMap::with_capacity(rows.len());
        for row in rows {
            let dep = row_to_deployment(row)?;
            map.insert(dep.service_name.clone(), dep);
        }
        Ok(map)
    }

    pub async fn update_deployment_status(
        &self,
        id: i64,
        status: DeploymentStatus,
        failure_reason: Option<&str>,
        failure_log_tail: Option<&str>,
    ) -> anyhow::Result<()> {
        let finished = matches!(
            status,
            DeploymentStatus::Succeeded | DeploymentStatus::RolledBack | DeploymentStatus::Failed
        );
        // Only active deployments move, so a stale leader can never reopen one that was
        // promoted, superseded or rolled back meanwhile.
        sqlx::query(
            r#"
            UPDATE deployments
            SET status = $2,
                failure_reason = COALESCE($3, failure_reason),
                failure_log_tail = COALESCE($4, failure_log_tail),
                finished_at = CASE WHEN $5 THEN now() ELSE finished_at END
            WHERE id = $1 AND status IN ('in_progress', 'awaiting_cutover')
            "#,
        )
        .bind(id)
        .bind(status.as_str())
        .bind(failure_reason)
        .bind(failure_log_tail)
        .bind(finished)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    // ---- Cron Jobs ----

    pub async fn apply_cron_job(&self, name: &str, spec: &CronManifest) -> anyhow::Result<()> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            r#"
            INSERT INTO cron_jobs (
                name, schedule, timezone, image, command, env_json, secret_refs, iam_role_arn,
                memory_mb, concurrency_policy, missed_policy, starting_deadline_seconds,
                start_timeout_seconds, max_runtime_seconds, suspended, updated_at
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8,
                $9, $10, $11, $12,
                $13, $14, $15, now()
            )
            ON CONFLICT (name) DO UPDATE SET
                schedule = EXCLUDED.schedule,
                timezone = EXCLUDED.timezone,
                image = EXCLUDED.image,
                command = EXCLUDED.command,
                env_json = EXCLUDED.env_json,
                secret_refs = EXCLUDED.secret_refs,
                iam_role_arn = EXCLUDED.iam_role_arn,
                memory_mb = EXCLUDED.memory_mb,
                concurrency_policy = EXCLUDED.concurrency_policy,
                missed_policy = EXCLUDED.missed_policy,
                starting_deadline_seconds = EXCLUDED.starting_deadline_seconds,
                start_timeout_seconds = EXCLUDED.start_timeout_seconds,
                max_runtime_seconds = EXCLUDED.max_runtime_seconds,
                suspended = EXCLUDED.suspended,
                updated_at = now()
            "#,
        )
        .bind(name)
        .bind(&spec.schedule)
        .bind(&spec.timezone)
        .bind(&spec.image)
        .bind(serde_json::to_value(&spec.command)?)
        .bind(serde_json::to_value(&spec.env)?)
        .bind(serde_json::to_value(&spec.secrets)?)
        .bind(&spec.iam_role_arn)
        .bind(spec.memory_mb)
        .bind(spec.concurrency_policy.as_str())
        .bind(spec.missed_policy.as_str())
        .bind(spec.starting_deadline_seconds)
        .bind(spec.start_timeout_seconds)
        .bind(spec.max_runtime_seconds)
        .bind(spec.suspended)
        .execute(&mut *tx)
        .await?;
        Self::bump_revision(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_cron_jobs(&self) -> anyhow::Result<Vec<CronJob>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            cron_job_cols!(),
            " FROM cron_jobs ORDER BY name"
        ))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(row_to_cron_job).collect()
    }

    pub async fn get_cron_job(&self, name: &str) -> anyhow::Result<Option<CronJob>> {
        let row = sqlx::query(concat!(
            "SELECT ",
            cron_job_cols!(),
            " FROM cron_jobs WHERE name = $1"
        ))
        .bind(name)
        .fetch_optional(&self.pool)
        .await?;
        row.map(row_to_cron_job).transpose()
    }

    pub async fn set_cron_suspended(&self, name: &str, suspended: bool) -> anyhow::Result<bool> {
        let res =
            sqlx::query("UPDATE cron_jobs SET suspended = $2, updated_at = now() WHERE name = $1")
                .bind(name)
                .bind(suspended)
                .execute(&self.pool)
                .await?;
        Ok(res.rows_affected() > 0)
    }

    /// Atomically claims a scheduled tick. Postgres `UNIQUE (cron_job_name, scheduled_at)`
    /// mathematically prevents double execution across nodes.
    pub async fn claim_cron_run(
        &self,
        cron_job_name: &str,
        scheduled_at: DateTime<Utc>,
        node_id: &str,
    ) -> anyhow::Result<Option<CronRun>> {
        self.claim_cron_run_with_policy(cron_job_name, scheduled_at, node_id, false, true)
            .await
    }

    /// Atomically claims a cron run while holding a `FOR UPDATE` row lock on `cron_jobs`.
    /// When `forbid_concurrent` is true, rejects the claim inside the same transaction if
    /// any `starting` or `running` run already exists (preventing manual vs scheduled races).
    /// Manual runs pass `advance_schedule = false` so they never move `last_scheduled_at`
    /// past a scheduled tick that has not been claimed yet.
    pub async fn claim_cron_run_with_policy(
        &self,
        cron_job_name: &str,
        scheduled_at: DateTime<Utc>,
        node_id: &str,
        forbid_concurrent: bool,
        advance_schedule: bool,
    ) -> anyhow::Result<Option<CronRun>> {
        let mut tx = self.pool.begin().await?;
        let locked = sqlx::query("SELECT name FROM cron_jobs WHERE name = $1 FOR UPDATE")
            .bind(cron_job_name)
            .fetch_optional(&mut *tx)
            .await?;
        if locked.is_none() {
            tx.commit().await?;
            return Ok(None);
        }
        if forbid_concurrent {
            let has_active: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM cron_runs WHERE cron_job_name = $1 AND status IN ('starting', 'running'))",
            )
            .bind(cron_job_name)
            .fetch_one(&mut *tx)
            .await?;
            if has_active {
                tx.commit().await?;
                return Ok(None);
            }
        }
        let row = sqlx::query(concat!(
            r#"
            INSERT INTO cron_runs (cron_job_name, scheduled_at, node_id, status)
            VALUES ($1, $2, $3, 'starting')
            ON CONFLICT (cron_job_name, scheduled_at) DO NOTHING
            RETURNING "#,
            cron_run_cols!(),
            r#"
            "#
        ))
        .bind(cron_job_name)
        .bind(scheduled_at)
        .bind(node_id)
        .fetch_optional(&mut *tx)
        .await?;
        if row.is_some() && advance_schedule {
            sqlx::query(
                "UPDATE cron_jobs SET last_scheduled_at = GREATEST(COALESCE(last_scheduled_at, $2), $2) WHERE name = $1",
            )
            .bind(cron_job_name)
            .bind(scheduled_at)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        row.map(row_to_cron_run).transpose()
    }

    pub async fn active_cron_runs(&self, cron_job_name: &str) -> anyhow::Result<Vec<CronRun>> {
        let rows = sqlx::query(
            concat!("SELECT ", cron_run_cols!(), " FROM cron_runs WHERE cron_job_name = $1 AND status IN ('starting', 'running') ORDER BY started_at DESC"),
        )
        .bind(cron_job_name)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(row_to_cron_run).collect()
    }

    /// Every `starting` or `running` cron run across all jobs and nodes.
    pub async fn list_all_active_cron_runs(&self) -> anyhow::Result<Vec<CronRun>> {
        let rows = sqlx::query(concat!(
            "SELECT ",
            cron_run_cols!(),
            " FROM cron_runs WHERE status IN ('starting', 'running') ORDER BY started_at"
        ))
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(row_to_cron_run).collect()
    }

    /// Fails every unfinished cron run owned by `node_id`. Called when a node agent starts:
    /// its previous process can no longer track those runs, so they would otherwise stay
    /// `running` until a later tick of the same job reaps them.
    pub async fn fail_unfinished_cron_runs(&self, node_id: &str) -> anyhow::Result<u64> {
        let res = sqlx::query(
            "UPDATE cron_runs SET status = 'failed', log_tail = COALESCE(log_tail, 'node agent restarted during this run'), finished_at = now() WHERE node_id = $1 AND status IN ('starting', 'running')",
        )
        .bind(node_id)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected())
    }

    pub async fn cron_run_status(&self, run_id: i64) -> anyhow::Result<Option<CronRunStatus>> {
        let status: Option<String> =
            sqlx::query_scalar("SELECT status FROM cron_runs WHERE id = $1")
                .bind(run_id)
                .fetch_optional(&self.pool)
                .await?;
        Ok(status.as_deref().and_then(CronRunStatus::parse))
    }

    pub async fn update_cron_run_started(
        &self,
        run_id: i64,
        container_id: &str,
    ) -> anyhow::Result<()> {
        sqlx::query("UPDATE cron_runs SET container_id = $2, status = 'running' WHERE id = $1 AND status = 'starting'")
            .bind(run_id)
            .bind(container_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Records a run's outcome. The first terminal status wins, so a run that was already
    /// reaped (timed out or replaced) keeps that outcome when its container exits later.
    pub async fn finish_cron_run(
        &self,
        run_id: i64,
        status: CronRunStatus,
        exit_code: Option<i32>,
        log_tail: Option<&str>,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "UPDATE cron_runs SET status = $2, exit_code = $3, log_tail = $4, finished_at = now() WHERE id = $1 AND status IN ('starting', 'running')",
        )
        .bind(run_id)
        .bind(status.as_str())
        .bind(exit_code)
        .bind(log_tail)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn list_cron_runs(
        &self,
        cron_job_name: Option<&str>,
        limit: i64,
    ) -> anyhow::Result<Vec<CronRun>> {
        let rows = match cron_job_name {
            Some(name) => {
                sqlx::query(concat!(
                    "SELECT ",
                    cron_run_cols!(),
                    " FROM cron_runs WHERE cron_job_name = $1 ORDER BY started_at DESC LIMIT $2"
                ))
                .bind(name)
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
            None => {
                sqlx::query(concat!(
                    "SELECT ",
                    cron_run_cols!(),
                    " FROM cron_runs ORDER BY started_at DESC LIMIT $1"
                ))
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
        };
        rows.into_iter().map(row_to_cron_run).collect()
    }

    // ---- Events ----

    pub async fn record_event(
        &self,
        kind: &str,
        service_name: Option<&str>,
        node_id: Option<&str>,
        instance_id: Option<&str>,
        message: &str,
        metadata: Value,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO events (kind, service_name, node_id, instance_id, message, metadata) VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(kind)
        .bind(service_name)
        .bind(node_id)
        .bind(instance_id)
        .bind(message)
        .bind(metadata)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn list_events(
        &self,
        service_name: Option<&str>,
        limit: i64,
    ) -> anyhow::Result<Vec<ClusterEvent>> {
        let rows = match service_name {
            Some(svc) => sqlx::query(concat!(
                "SELECT ",
                event_cols!(),
                " FROM events WHERE service_name = $1 ORDER BY created_at DESC, id DESC LIMIT $2"
            ))
            .bind(svc)
            .bind(limit)
            .fetch_all(&self.pool)
            .await?,
            None => {
                sqlx::query(concat!(
                    "SELECT ",
                    event_cols!(),
                    " FROM events ORDER BY created_at DESC, id DESC LIMIT $1"
                ))
                .bind(limit)
                .fetch_all(&self.pool)
                .await?
            }
        };
        Ok(rows
            .into_iter()
            .map(|r| ClusterEvent {
                id: r.get("id"),
                kind: r.get("kind"),
                service_name: r.get("service_name"),
                node_id: r.get("node_id"),
                instance_id: r.get("instance_id"),
                message: r.get("message"),
                metadata: r.get("metadata"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    /// Deletes old operational history in bounded batches: ended instances after 14 days,
    /// finished cron runs and events after 30 days, and finished deployments after 90 days
    /// (always keeping each service's latest 20, which image GC and rollback read).
    /// Returns the number of rows removed.
    pub async fn prune_history(&self) -> anyhow::Result<u64> {
        let statements = [
            "DELETE FROM instances WHERE id IN (SELECT id FROM instances WHERE status IN ('stopped', 'failed') AND updated_at < now() - interval '14 days' LIMIT 5000)",
            "DELETE FROM cron_runs WHERE id IN (SELECT id FROM cron_runs WHERE status NOT IN ('starting', 'running') AND started_at < now() - interval '30 days' LIMIT 5000)",
            "DELETE FROM events WHERE id IN (SELECT id FROM events WHERE created_at < now() - interval '30 days' LIMIT 5000)",
            r#"DELETE FROM deployments WHERE id IN (
                SELECT id FROM (
                    SELECT id, finished_at,
                           row_number() OVER (PARTITION BY service_name ORDER BY created_at DESC) AS rn
                    FROM deployments
                ) ranked
                WHERE rn > 20 AND finished_at < now() - interval '90 days'
                LIMIT 5000
            )"#,
        ];
        let mut removed = 0;
        for sql in statements {
            removed += sqlx::query(sql).execute(&self.pool).await?.rows_affected();
        }
        Ok(removed)
    }

    // ---- Admin UI ----

    /// Everything the admin UI needs beyond the agent's live snapshot, in one round trip:
    /// leader, recently ended instances, deployments, cron jobs and runs, and events.
    /// Selects metadata only: env keys without values and no log tails, so the payload
    /// stays small and never carries anything secret-looking.
    pub async fn admin_ui_extras(&self) -> anyhow::Result<Value> {
        let v: Value = sqlx::query_scalar(
            r#"
            SELECT json_build_object(
              'leader', (SELECT holder_node_id FROM leases WHERE name = 'leader' AND expires_at >= now()),
              'nodes', COALESCE((SELECT json_agg(t) FROM (
                  SELECT id, vpc_ip, tailscale_ip, admin_port, az, status,
                         cpu_millicores, memory_mb, agent_version, last_heartbeat_at
                  FROM nodes ORDER BY id) t), '[]'::json),
              'recent_instances', COALESCE((SELECT json_agg(t) FROM (
                  SELECT id, service_name, node_id, slot, generation, image, config_hash, secrets_digest,
                         host_port, container_id, status, exit_reason, exit_code,
                         (log_tail IS NOT NULL) AS has_log_tail, drain_started_at, started_at, updated_at
                  FROM instances WHERE status IN ('stopped', 'failed')
                  ORDER BY updated_at DESC LIMIT 40) t), '[]'::json),
              'deployments', COALESCE((SELECT json_agg(t) FROM (
                  SELECT id, service_name, from_image, to_image, strategy, target_slot, generation, status,
                         failure_reason, (failure_log_tail IS NOT NULL) AS has_log_tail, created_at, finished_at
                  FROM deployments ORDER BY created_at DESC LIMIT 50) t), '[]'::json),
              'cron_jobs', COALESCE((SELECT json_agg(t) FROM (
                  SELECT name, schedule, timezone, image, command,
                         (SELECT COALESCE(json_agg(k ORDER BY k), '[]'::json) FROM jsonb_object_keys(env_json) k) AS env_keys,
                         secret_refs, iam_role_arn, memory_mb, concurrency_policy, missed_policy,
                         starting_deadline_seconds, start_timeout_seconds, max_runtime_seconds,
                         suspended, last_scheduled_at, updated_at
                  FROM cron_jobs ORDER BY name) t), '[]'::json),
              'cron_runs', COALESCE((SELECT json_agg(t) FROM (
                  SELECT id, cron_job_name, scheduled_at, node_id, container_id, status, exit_code,
                         (log_tail IS NOT NULL) AS has_log_tail, started_at, finished_at
                  FROM cron_runs ORDER BY started_at DESC LIMIT 50) t), '[]'::json),
              'events', COALESCE((SELECT json_agg(t) FROM (
                  SELECT id, kind, service_name, node_id, instance_id, message, metadata, created_at
                  FROM events ORDER BY created_at DESC, id DESC LIMIT 100) t), '[]'::json)
            )
            "#,
        )
        .fetch_one(&self.pool)
        .await?;
        Ok(v)
    }

    pub async fn get_instance(&self, id: &str) -> anyhow::Result<Option<Instance>> {
        let row = sqlx::query(concat!(
            "SELECT ",
            instance_cols!(),
            " FROM instances WHERE id = $1"
        ))
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(row_to_instance).transpose()
    }

    /// Persisted crash/failure log tail of a deployment or cron run.
    pub async fn persisted_log_tail(&self, kind: &str, id: i64) -> anyhow::Result<Option<String>> {
        let sql = match kind {
            "deployment" => "SELECT failure_log_tail FROM deployments WHERE id = $1",
            "cron_run" => "SELECT log_tail FROM cron_runs WHERE id = $1",
            _ => return Err(anyhow!("unknown log tail kind '{kind}'")),
        };
        let tail: Option<Option<String>> = sqlx::query_scalar(sql)
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(tail.flatten())
    }

    // ---- Snapshot ----

    pub async fn load_snapshot(&self) -> anyhow::Result<ClusterSnapshot> {
        let revision = self.get_revision().await?;
        let nodes = self.list_nodes().await?;
        let services = self.list_services().await?;
        let instances = self.list_instances(None, true).await?;
        let routes = self.list_routes().await?;
        Ok(ClusterSnapshot {
            revision,
            captured_at: Utc::now(),
            nodes,
            services,
            instances,
            routes,
        })
    }
}

fn row_to_node(r: sqlx::postgres::PgRow) -> anyhow::Result<Node> {
    let status_str: String = r.get("status");
    Ok(Node {
        id: r.get("id"),
        vpc_ip: r.get("vpc_ip"),
        tailscale_ip: r.get("tailscale_ip"),
        admin_port: r.get("admin_port"),
        az: r.get("az"),
        status: NodeStatus::parse(&status_str)
            .ok_or_else(|| anyhow!("invalid node status '{status_str}'"))?,
        cpu_millicores: r.get("cpu_millicores"),
        memory_mb: r.get("memory_mb"),
        agent_version: r.get("agent_version"),
        last_heartbeat_at: r.get("last_heartbeat_at"),
    })
}

fn row_to_service(r: sqlx::postgres::PgRow) -> anyhow::Result<Service> {
    let strategy_str: String = r.get("strategy");
    let slot_str: String = r.get("active_slot");
    let depends_on: Vec<String> = serde_json::from_value(r.get("depends_on"))?;
    let command: Vec<String> = serde_json::from_value(r.get("command"))?;
    let env: BTreeMap<String, String> = serde_json::from_value(r.get("env_json"))?;
    let secret_refs: Vec<SecretRef> = serde_json::from_value(r.get("secret_refs"))?;
    Ok(Service {
        name: r.get("name"),
        image: r.get("image"),
        replicas: r.get("replicas"),
        strategy: DeployStrategy::parse(&strategy_str)
            .ok_or_else(|| anyhow!("invalid strategy '{strategy_str}'"))?,
        active_slot: Slot::parse(&slot_str).ok_or_else(|| anyhow!("invalid slot '{slot_str}'"))?,
        container_port: r.get("container_port"),
        health_path: r.get("health_path"),
        drain_seconds: r.get("drain_seconds"),
        deploy_timeout_seconds: r.get("deploy_timeout_seconds"),
        spread_across_nodes: r.get("spread_across_nodes"),
        cpu_weight: r.get("cpu_weight"),
        memory_mb: r.get("memory_mb"),
        scratch_mb: r.get("scratch_mb"),
        iam_role_arn: r.get("iam_role_arn"),
        depends_on,
        command,
        env,
        secret_refs,
        secrets_digest: r.get("secrets_digest"),
        config_hash: r.get("config_hash"),
        desired_generation: r.get("desired_generation"),
        previous_image: r.get("previous_image"),
        updated_at: r.get("updated_at"),
    })
}

fn row_to_instance(r: sqlx::postgres::PgRow) -> anyhow::Result<Instance> {
    let slot_str: String = r.get("slot");
    let status_str: String = r.get("status");
    Ok(Instance {
        id: r.get("id"),
        service_name: r.get("service_name"),
        node_id: r.get("node_id"),
        slot: Slot::parse(&slot_str).ok_or_else(|| anyhow!("invalid slot '{slot_str}'"))?,
        generation: r.get("generation"),
        image: r.get("image"),
        config_hash: r.get("config_hash"),
        secrets_digest: r.get("secrets_digest"),
        host_port: r.get("host_port"),
        container_id: r.get("container_id"),
        status: InstanceStatus::parse(&status_str)
            .ok_or_else(|| anyhow!("invalid instance status '{status_str}'"))?,
        exit_reason: r.get("exit_reason"),
        exit_code: r.get("exit_code"),
        log_tail: r.get("log_tail"),
        drain_started_at: r.get("drain_started_at"),
        started_at: r.get("started_at"),
        updated_at: r.get("updated_at"),
    })
}

fn row_to_route(r: sqlx::postgres::PgRow) -> anyhow::Result<Route> {
    let mt: String = r.get("match_type");
    Ok(Route {
        id: r.get("id"),
        host: r.get("host"),
        path: r.get("path"),
        match_type: MatchType::parse(&mt).ok_or_else(|| anyhow!("invalid match_type '{mt}'"))?,
        service_name: r.get("service_name"),
        blue_weight: r.get("blue_weight"),
        green_weight: r.get("green_weight"),
        preserve_host: r.get("preserve_host"),
    })
}

fn row_to_deployment(r: sqlx::postgres::PgRow) -> anyhow::Result<Deployment> {
    let strategy_str: String = r.get("strategy");
    let slot_str: String = r.get("target_slot");
    let status_str: String = r.get("status");
    Ok(Deployment {
        id: r.get("id"),
        service_name: r.get("service_name"),
        from_image: r.get("from_image"),
        to_image: r.get("to_image"),
        strategy: DeployStrategy::parse(&strategy_str)
            .ok_or_else(|| anyhow!("invalid strategy '{strategy_str}'"))?,
        target_slot: Slot::parse(&slot_str).ok_or_else(|| anyhow!("invalid slot '{slot_str}'"))?,
        generation: r.get("generation"),
        status: DeploymentStatus::parse(&status_str)
            .ok_or_else(|| anyhow!("invalid deployment status '{status_str}'"))?,
        failure_reason: r.get("failure_reason"),
        failure_log_tail: r.get("failure_log_tail"),
        created_at: r.get("created_at"),
        finished_at: r.get("finished_at"),
    })
}

fn row_to_cron_job(r: sqlx::postgres::PgRow) -> anyhow::Result<CronJob> {
    let cp: String = r.get("concurrency_policy");
    let mp: String = r.get("missed_policy");
    Ok(CronJob {
        name: r.get("name"),
        schedule: r.get("schedule"),
        timezone: r.get("timezone"),
        image: r.get("image"),
        command: serde_json::from_value(r.get("command"))?,
        env: serde_json::from_value(r.get("env_json"))?,
        secret_refs: serde_json::from_value(r.get("secret_refs"))?,
        iam_role_arn: r.get("iam_role_arn"),
        memory_mb: r.get("memory_mb"),
        concurrency_policy: ConcurrencyPolicy::parse(&cp)
            .ok_or_else(|| anyhow!("invalid concurrency_policy '{cp}'"))?,
        missed_policy: MissedPolicy::parse(&mp)
            .ok_or_else(|| anyhow!("invalid missed_policy '{mp}'"))?,
        starting_deadline_seconds: r.get("starting_deadline_seconds"),
        start_timeout_seconds: r.get("start_timeout_seconds"),
        max_runtime_seconds: r.get("max_runtime_seconds"),
        suspended: r.get("suspended"),
        last_scheduled_at: r.get("last_scheduled_at"),
        updated_at: r.get("updated_at"),
    })
}

fn row_to_cron_run(r: sqlx::postgres::PgRow) -> anyhow::Result<CronRun> {
    let st: String = r.get("status");
    Ok(CronRun {
        id: r.get("id"),
        cron_job_name: r.get("cron_job_name"),
        scheduled_at: r.get("scheduled_at"),
        node_id: r.get("node_id"),
        container_id: r.get("container_id"),
        status: CronRunStatus::parse(&st)
            .ok_or_else(|| anyhow!("invalid cron run status '{st}'"))?,
        exit_code: r.get("exit_code"),
        log_tail: r.get("log_tail"),
        started_at: r.get("started_at"),
        finished_at: r.get("finished_at"),
    })
}

fn find_system_ca_bundle() -> Option<&'static str> {
    const CANDIDATES: &[&str] = &[
        "/etc/pki/tls/certs/ca-bundle.crt",
        "/etc/ssl/certs/ca-certificates.crt",
        "/etc/ssl/cert.pem",
        "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    ];
    CANDIDATES
        .iter()
        .copied()
        .find(|p| std::path::Path::new(p).exists())
}
