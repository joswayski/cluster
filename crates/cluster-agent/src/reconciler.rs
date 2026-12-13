use crate::iam::LocalIamBroker;
use crate::secrets::SecretProvider;
use arc_swap::ArcSwap;
use chrono::{Duration, Utc};
use cluster_core::{
    ClusterSnapshot, DeployStrategy, DeploymentStatus, Instance, InstanceStatus,
    LocalSnapshotCache, Node, NodeStatus, Service, Store, compute_config_hash,
};
use cluster_proxy::RoutingTable;
use cluster_runtime::{ContainerRuntime, ContainerSpec};
use serde_json::json;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tracing::{error, info, warn};

/// Converts a service name like `caper-api` into an uppercase env identifier `CAPER_API`.
fn service_env_ident(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect()
}

/// Builds cluster-wide service discovery mappings for every HTTP service:
/// - `/etc/hosts` entries for BOTH `<service>` and `<service>.cluster.internal` pointing to
///   `proxy_ip` (the node-local `10.88.0.1` bridge IP on `OciRuntime`, immune to VPC IP changes).
/// - Default env vars `CLUSTER_SERVICE_<UPPER_NAME>_URL=http://<service>.cluster.internal:8080`
///   so any worker, cron job, or API can call any service without declaring `depends_on`.
pub fn build_service_discovery(
    services: &[Service],
    proxy_ip: &str,
) -> (Vec<String>, BTreeMap<String, String>) {
    let mut http_services: Vec<&Service> = services
        .iter()
        .filter(|s| s.container_port.is_some())
        .collect();
    http_services.sort_by(|a, b| a.name.cmp(&b.name));

    let mut extra_hosts = Vec::with_capacity(http_services.len() * 2);
    let mut env_urls = BTreeMap::new();
    for svc in http_services {
        extra_hosts.push(format!("{}:{proxy_ip}", svc.name));
        extra_hosts.push(format!("{}.cluster.internal:{proxy_ip}", svc.name));
        env_urls.insert(
            format!("CLUSTER_SERVICE_{}_URL", service_env_ident(&svc.name)),
            format!("http://{}.cluster.internal:8080", svc.name),
        );
    }
    (extra_hosts, env_urls)
}

#[derive(Debug, Clone)]
pub struct AgentConfig {
    pub node_id: String,
    pub vpc_ip: String,
    pub tailscale_ip: Option<String>,
    pub admin_port: i32,
    pub iam_broker_port: i32,
    pub az: String,
    pub cpu_millicores: i32,
    pub memory_mb: i32,
    pub scratch_root: String,
    pub cache_path: String,
    pub health_http_timeout_ms: u64,
    /// Minimum time an instance remains in `draining` before SIGTERM so all
    /// Pingora proxies observe the revision and stop sending new traffic.
    pub min_drain_propagation_ms: i64,
    pub skip_http_health_probe: bool,
}

impl Default for AgentConfig {
    fn default() -> Self {
        Self {
            node_id: "node-1".to_string(),
            vpc_ip: "127.0.0.1".to_string(),
            tailscale_ip: None,
            admin_port: 9443,
            iam_broker_port: 9444,
            az: "local".to_string(),
            cpu_millicores: 2000,
            memory_mb: 4096,
            scratch_root: "/var/tmp/cluster-scratch".to_string(),
            cache_path: "/var/lib/cluster/snapshot.json".to_string(),
            health_http_timeout_ms: 2000,
            min_drain_propagation_ms: 1500,
            skip_http_health_probe: false,
        }
    }
}

pub struct Agent {
    pub config: AgentConfig,
    pub store: Store,
    pub runtime: Arc<dyn ContainerRuntime>,
    pub secrets: Arc<dyn SecretProvider>,
    pub iam: LocalIamBroker,
    pub routing_table: Arc<ArcSwap<RoutingTable>>,
    pub snapshot_cache: LocalSnapshotCache,
    http: reqwest::Client,
    last_revision: Mutex<i64>,
    last_snapshot: Mutex<Option<Arc<ClusterSnapshot>>>,
    last_synced_hosts: Mutex<Vec<String>>,
    last_orphan_sweep: Mutex<Option<Instant>>,
    last_stale_node_check: Mutex<Option<Instant>>,
    /// When this node last confirmed the leader lease (taken before the query was sent).
    leader_confirmed_at: Mutex<Option<Instant>>,
    instance_iam_tokens: Mutex<HashMap<String, String>>,
    /// Draining instances whose stop runs in the background, so a slow SIGTERM grace
    /// period never stalls this node's reconcile loop and routing-table refresh.
    stopping: Arc<Mutex<HashSet<String>>>,
    image_pulls: Mutex<HashMap<String, PullReceiver>>,
}

type PullReceiver = tokio::sync::watch::Receiver<Option<Result<(), String>>>;

/// How long a reconcile tick waits on an image pull before moving on. Cached images
/// finish well within it, so starting them never costs an extra tick.
const PULL_WAIT: std::time::Duration = std::time::Duration::from_millis(500);
/// Failed instances within this window slow down rescheduling of the same generation.
const CRASH_WINDOW_SECS: i64 = 600;
/// How long a node stays silent before the leader removes it from the cluster.
const DEPARTED_NODE_SECS: i64 = 3600;
const CRASH_BACKOFF_BASE_SECS: f64 = 5.0;
const CRASH_BACKOFF_MAX_SECS: f64 = 300.0;

enum StartOutcome {
    /// The container is running (healthy or still being probed).
    Live(String),
    /// The image is still being pulled; check again next tick.
    Pending,
    /// The instance ended (failed here, or drained/failed elsewhere mid-start) and its
    /// container was cleaned up.
    Failed,
}

/// Seconds to keep waiting before replacing a crashed generation again. A single crash
/// is replaced at once; from the second failure the wait starts at 5s and doubles per
/// failure up to 5 minutes. `None` when no wait is needed.
fn crash_backoff_remaining(failures: i64, since_last_secs: Option<f64>) -> Option<f64> {
    if failures <= 1 {
        return None;
    }
    let exponent = (failures - 2).min(16) as i32;
    let delay = (CRASH_BACKOFF_BASE_SECS * 2f64.powi(exponent)).min(CRASH_BACKOFF_MAX_SECS);
    let remaining = delay - since_last_secs.unwrap_or(0.0);
    (remaining > 0.0).then_some(remaining)
}

impl Agent {
    pub fn new(
        config: AgentConfig,
        store: Store,
        runtime: Arc<dyn ContainerRuntime>,
        secrets: Arc<dyn SecretProvider>,
        iam: LocalIamBroker,
        routing_table: Arc<ArcSwap<RoutingTable>>,
    ) -> Self {
        let snapshot_cache = LocalSnapshotCache::new(&config.cache_path);
        // Hydrate proxy routing table from local disk cache immediately on boot
        // so traffic keeps flowing even if Postgres is temporarily unreachable.
        let mut initial_snapshot = None;
        if let Ok(Some(cached)) = snapshot_cache.load() {
            let table = RoutingTable::from_snapshot(&cached, &config.node_id);
            routing_table.store(Arc::new(table));
            info!(
                revision = cached.revision,
                "hydrated routing table from local cache"
            );
            initial_snapshot = Some(Arc::new(cached));
        }
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_millis(
                config.health_http_timeout_ms,
            ))
            .build()
            .expect("valid reqwest client");
        Self {
            config,
            store,
            runtime,
            secrets,
            iam,
            routing_table,
            snapshot_cache,
            http,
            last_revision: Mutex::new(-1),
            last_snapshot: Mutex::new(initial_snapshot),
            last_synced_hosts: Mutex::new(Vec::new()),
            last_orphan_sweep: Mutex::new(None),
            last_stale_node_check: Mutex::new(None),
            leader_confirmed_at: Mutex::new(None),
            instance_iam_tokens: Mutex::new(HashMap::new()),
            stopping: Arc::new(Mutex::new(HashSet::new())),
            image_pulls: Mutex::new(HashMap::new()),
        }
    }

    /// Pulls `image` in a background task so a slow registry never stalls the reconcile
    /// loop (health checks, drains, and leader duties for every other instance).
    /// Returns `None` while the pull is still running, then its result once.
    async fn poll_image_pull(&self, image: &str) -> Option<Result<(), String>> {
        let mut rx = {
            let mut pulls = self.image_pulls.lock().unwrap();
            pulls
                .entry(image.to_string())
                .or_insert_with(|| {
                    let (tx, rx) = tokio::sync::watch::channel(None);
                    let runtime = self.runtime.clone();
                    let image = image.to_string();
                    tokio::spawn(async move {
                        let res = runtime
                            .pull_image(&image)
                            .await
                            .map_err(|e| format!("{e:#}"));
                        let _ = tx.send(Some(res));
                    });
                    rx
                })
                .clone()
        };
        let result = match tokio::time::timeout(PULL_WAIT, rx.wait_for(Option::is_some)).await {
            Err(_still_pulling) => return None,
            Ok(Ok(done)) => done.clone().unwrap_or(Ok(())),
            Ok(Err(_)) => Err("image pull task stopped unexpectedly".to_string()),
        };
        self.image_pulls.lock().unwrap().remove(image);
        Some(result)
    }

    /// Returns the most recently loaded in-memory snapshot without hitting disk or Postgres.
    pub fn latest_snapshot(&self) -> Option<Arc<ClusterSnapshot>> {
        self.last_snapshot.lock().unwrap().clone()
    }

    fn internal_proxy_ip(&self) -> &str {
        self.runtime
            .internal_proxy_ip()
            .unwrap_or(&self.config.vpc_ip)
    }

    pub async fn register_node(&self) -> anyhow::Result<()> {
        self.store
            .upsert_node(
                &self.config.node_id,
                &self.config.vpc_ip,
                self.config.tailscale_ip.as_deref(),
                self.config.admin_port,
                &self.config.az,
                self.config.cpu_millicores,
                self.config.memory_mb,
                env!("CARGO_PKG_VERSION"),
            )
            .await
    }

    /// Runs one full level-triggered reconciliation cycle:
    /// 1) Refresh snapshot + Pingora routing table + local disk cache
    /// 2) If this node acquires the short Postgres leader lease, run cluster placement,
    ///    rollout state machine, auto-rollback, and stale-node detection
    /// 3) Reconcile every local instance assigned to this node (start, probe, drain -> SIGTERM)
    pub async fn reconcile_once(&self) -> anyhow::Result<Arc<ClusterSnapshot>> {
        let snapshot = self.refresh_snapshot(false).await?;

        let is_leader = self.hold_leader_lease().await?;

        let leader_mutated = if is_leader {
            self.reconcile_as_leader(&snapshot).await?
        } else {
            false
        };

        // Reload snapshot if leader made scheduling changes so this node acts immediately.
        let snapshot = if leader_mutated {
            self.refresh_snapshot(false).await?
        } else {
            snapshot
        };

        let local_mutated = self.reconcile_local_instances(&snapshot).await?;
        if local_mutated {
            self.refresh_snapshot(false).await
        } else {
            Ok(snapshot)
        }
    }

    /// Confirms or takes the 15s leader lease. A lease this node confirmed less than 5s
    /// ago is still valid for 10s, so the leader writes it every 5s instead of every tick.
    async fn hold_leader_lease(&self) -> anyhow::Result<bool> {
        const RECONFIRM_AFTER: std::time::Duration = std::time::Duration::from_secs(5);
        if self
            .leader_confirmed_at
            .lock()
            .unwrap()
            .is_some_and(|t| t.elapsed() < RECONFIRM_AFTER)
        {
            return Ok(true);
        }
        let asked_at = Instant::now();
        let held = self
            .store
            .try_acquire_lease("leader", &self.config.node_id, Duration::seconds(15))
            .await;
        *self.leader_confirmed_at.lock().unwrap() = matches!(held, Ok(true)).then_some(asked_at);
        held
    }

    pub async fn refresh_snapshot(&self, force: bool) -> anyhow::Result<Arc<ClusterSnapshot>> {
        let rev = self.store.get_revision().await?;
        let last = *self.last_revision.lock().unwrap();
        if !force && rev == last {
            if let Some(cached) = self.last_snapshot.lock().unwrap().clone() {
                return Ok(cached);
            }
            if let Ok(Some(cached)) = self.snapshot_cache.load() {
                let cached = Arc::new(cached);
                *self.last_snapshot.lock().unwrap() = Some(cached.clone());
                return Ok(cached);
            }
        }
        let snapshot = self.store.load_snapshot().await?;
        let table = RoutingTable::from_snapshot(&snapshot, &self.config.node_id);
        self.routing_table.store(Arc::new(table));
        if let Err(err) = self.snapshot_cache.save(&snapshot) {
            warn!(error = %err, "failed to save local snapshot cache");
        }

        // Live-sync `/etc/hosts` inside already-running containers whenever the service list changes.
        let (extra_hosts, _) =
            build_service_discovery(&snapshot.services, self.internal_proxy_ip());
        let hosts_changed = {
            let mut prev = self.last_synced_hosts.lock().unwrap();
            if *prev != extra_hosts {
                *prev = extra_hosts.clone();
                true
            } else {
                false
            }
        };
        if hosts_changed && let Err(err) = self.runtime.sync_hosts(&extra_hosts).await {
            warn!(error = %err, "failed to sync /etc/hosts in running containers");
        }

        let snapshot = Arc::new(snapshot);
        *self.last_revision.lock().unwrap() = snapshot.revision;
        *self.last_snapshot.lock().unwrap() = Some(snapshot.clone());
        Ok(snapshot)
    }

    pub async fn sync_secrets_once(
        &self,
        only_service: Option<&str>,
    ) -> anyhow::Result<Vec<String>> {
        let services = self.store.list_services().await?;
        let mut updated = Vec::new();
        let mut first_error = None;
        for svc in services {
            if let Some(target) = only_service
                && svc.name != target
            {
                continue;
            }
            if svc.secret_refs.is_empty() {
                continue;
            }
            // One unreadable secret must not block rotation for every other service.
            let changed = match self.secrets.compute_digest(&svc.secret_refs).await {
                Ok(digest) => self
                    .store
                    .update_service_secrets_digest(&svc.name, &digest)
                    .await
                    .map(|changed| changed.then_some(digest)),
                Err(err) => Err(err),
            };
            let digest = match changed {
                Ok(Some(digest)) => digest,
                Ok(None) => continue,
                Err(err) => {
                    warn!(service = %svc.name, error = %err, "secrets sync failed for service");
                    first_error.get_or_insert(err.context(format!("service '{}'", svc.name)));
                    continue;
                }
            };
            info!(service = %svc.name, digest = %digest, "secret version changed; triggering rolling update");
            let _ = self
                .store
                .record_event(
                    "secret.synced",
                    Some(&svc.name),
                    Some(&self.config.node_id),
                    None,
                    &format!("Secrets digest updated to {digest}; rolling update scheduled"),
                    json!({ "secrets_digest": digest }),
                )
                .await;
            updated.push(svc.name);
        }
        match first_error {
            Some(err) if updated.is_empty() => Err(err),
            _ => Ok(updated),
        }
    }

    pub async fn prune_images_once(&self) -> anyhow::Result<usize> {
        let services = self.store.list_services().await?;
        // Cron images run for minutes a day; keeping them avoids a full re-pull every run.
        let mut keep: HashSet<String> = self
            .store
            .list_cron_jobs()
            .await?
            .into_iter()
            .map(|job| job.image)
            .collect();
        // Live instances can run another image than their service mid-rollout or after a
        // rollback.
        if let Some(snapshot) = self.latest_snapshot() {
            for inst in snapshot.instances.iter().filter(|i| i.status.is_live()) {
                keep.insert(inst.image.clone());
            }
        }
        for svc in services {
            keep.insert(svc.image);
            if let Some(prev) = svc.previous_image {
                keep.insert(prev);
            }
            for dep in self.store.list_deployments(&svc.name, 2).await? {
                keep.insert(dep.to_image);
                if let Some(from) = dep.from_image {
                    keep.insert(from);
                }
            }
        }
        self.runtime.prune_unused_images(&keep).await
    }

    async fn reconcile_as_leader(&self, snapshot: &ClusterSnapshot) -> anyhow::Result<bool> {
        let mut mutated = false;

        // Check for stale nodes every 5s (saves a Postgres write query on 4 out of 5 idle ticks
        // while keeping stale detection well within the 20s timeout window).
        let check_stale = {
            let mut last = self.last_stale_node_check.lock().unwrap();
            let due = last.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(5));
            if due {
                *last = Some(Instant::now());
            }
            due
        };
        let stale = if check_stale {
            self.store
                .mark_stale_nodes_offline(Duration::seconds(20))
                .await?
        } else {
            Default::default()
        };
        let offline = stale.newly_offline;
        if !offline.is_empty() {
            mutated = true;
        }
        for node_id in &stale.lost_while_draining {
            warn!(node = %node_id, "draining node stopped heartbeating; replacing its instances");
        }
        for node_id in &offline {
            warn!(node = %node_id, "marked stale node offline");
            let _ = self
                .store
                .record_event(
                    "node.offline",
                    None,
                    Some(node_id),
                    None,
                    "Node missed heartbeats for >20s; marked offline",
                    json!({}),
                )
                .await;
        }

        let ready_nodes: Vec<&Node> = snapshot
            .nodes
            .iter()
            .filter(|n| n.status == NodeStatus::Ready && !offline.contains(&n.id))
            .collect();
        let mut node_status: HashMap<&str, NodeStatus> = snapshot
            .nodes
            .iter()
            .map(|n| (n.id.as_str(), n.status))
            .collect();
        // Nodes that went silent are gone for this pass too, so their instances (failed
        // below) never count toward a service's healthy capacity.
        for node_id in offline.iter().chain(&stale.lost_while_draining) {
            node_status.insert(node_id.as_str(), NodeStatus::Offline);
        }

        // Mark instances on offline nodes (or silent draining nodes) as failed so
        // replacements schedule immediately.
        for inst in &snapshot.instances {
            if inst.status.is_live()
                && node_status.get(inst.node_id.as_str()) == Some(&NodeStatus::Offline)
            {
                self.store
                    .finish_instance(
                        &inst.id,
                        InstanceStatus::Failed,
                        Some("node_offline"),
                        None,
                        None,
                    )
                    .await?;
                mutated = true;
            }
        }

        // Forget nodes that have been silent for an hour and hold nothing: a replaced
        // machine comes back under a new node ID, so the old row would stay offline forever.
        for node in &snapshot.nodes {
            if matches!(node.status, NodeStatus::Offline | NodeStatus::Draining)
                && Utc::now() - node.last_heartbeat_at > Duration::seconds(DEPARTED_NODE_SECS)
            {
                match self.store.remove_node(&node.id).await {
                    Ok(()) => {
                        mutated = true;
                        info!(node = %node.id, "removed node that stopped heartbeating an hour ago");
                        let _ = self
                            .store
                            .record_event(
                                "node.removed",
                                None,
                                Some(&node.id),
                                None,
                                "Node silent for an hour; removed",
                                json!({}),
                            )
                            .await;
                    }
                    Err(err) => {
                        tracing::debug!(node = %node.id, error = %err, "departed node not removable yet")
                    }
                }
            }
        }

        if ready_nodes.is_empty() {
            return Ok(mutated);
        }

        // Count live instances per node for balanced placement.
        let mut load_by_node: HashMap<String, usize> =
            ready_nodes.iter().map(|n| (n.id.clone(), 0usize)).collect();
        for inst in &snapshot.instances {
            if inst.status.is_live()
                && let Some(c) = load_by_node.get_mut(&inst.node_id)
            {
                *c += 1;
            }
        }

        // Fetch all active deployments in ONE Postgres query instead of N per-service queries.
        let active_deployments = self.store.list_active_deployments().await?;

        for svc in &snapshot.services {
            // Re-confirm the lease before each service once 5s passed since it was last
            // confirmed (measured from that query, not from the start of this loop), so a
            // slow tick can never act on a lease that already expired.
            if !self.hold_leader_lease().await? {
                warn!(
                    node = %self.config.node_id,
                    service = %svc.name,
                    "lost leader lease mid-reconcile; yielding immediately"
                );
                return Ok(mutated);
            }
            if self
                .reconcile_service_as_leader(
                    svc,
                    active_deployments.get(&svc.name),
                    snapshot,
                    &ready_nodes,
                    &node_status,
                    &mut load_by_node,
                )
                .await?
            {
                mutated = true;
            }
        }

        Ok(mutated)
    }

    async fn reconcile_service_as_leader(
        &self,
        svc: &Service,
        active_dep: Option<&cluster_core::Deployment>,
        snapshot: &ClusterSnapshot,
        ready_nodes: &[&Node],
        node_status: &HashMap<&str, NodeStatus>,
        load_by_node: &mut HashMap<String, usize>,
    ) -> anyhow::Result<bool> {
        let mut mutated = false;
        // A deployment committed after this tick's snapshot belongs to a newer generation than
        // the service we see; acting on it would judge (or "succeed") the old generation.
        let active_dep = active_dep.filter(|d| d.generation <= svc.desired_generation);
        let target_slot = match (active_dep, svc.strategy) {
            (Some(dep), DeployStrategy::BlueGreen) => dep.target_slot,
            _ => svc.active_slot,
        };

        // Instances on offline nodes were just failed above; the snapshot predates that.
        let all_live: Vec<&Instance> = snapshot
            .instances
            .iter()
            .filter(|i| {
                i.service_name == svc.name
                    && i.status.is_live()
                    && node_status.get(i.node_id.as_str()) != Some(&NodeStatus::Offline)
            })
            .collect();

        // Check for automatic rollback on active deployments.
        if let Some(dep) = active_dep
            && dep.status == DeploymentStatus::InProgress
        {
            // Losing a node is not the new image's fault, so it never triggers a rollback.
            let failed_for_gen = self
                .store
                .first_generation_failure(&svc.name, dep.generation)
                .await?;
            let failed_for_gen = failed_for_gen.as_ref();
            let timed_out = Utc::now() - dep.created_at
                > Duration::seconds(i64::from(svc.deploy_timeout_seconds));
            let reason = failed_for_gen
                .and_then(|f| f.exit_reason.clone())
                .unwrap_or_else(|| "deploy_timeout".to_string());
            let log_tail = failed_for_gen.and_then(|f| f.log_tail.clone());

            // A first deploy has nothing to roll back to: once it times out, close it as
            // failed instead of leaving it `in_progress` (and `--wait` blocked) forever.
            if svc.previous_image.is_none() && timed_out {
                warn!(service = %svc.name, reason = %reason, "first deployment failed with nothing to roll back to");
                self.store
                    .update_deployment_status(
                        dep.id,
                        DeploymentStatus::Failed,
                        Some(&reason),
                        log_tail.as_deref(),
                    )
                    .await?;
                let _ = self
                    .store
                    .record_event(
                        "deploy.failed",
                        Some(&svc.name),
                        Some(&self.config.node_id),
                        None,
                        &format!(
                            "Deployment #{} failed ({reason}); nothing to roll back to",
                            dep.id
                        ),
                        json!({ "deployment_id": dep.id, "reason": reason }),
                    )
                    .await;
                return Ok(true);
            }

            if (failed_for_gen.is_some() || timed_out) && svc.previous_image.is_some() {
                warn!(service = %svc.name, reason = %reason, "auto-rolling back failed deployment");

                // Drain any broken instances belonging to the failed generation.
                for inst in &all_live {
                    if inst.generation == dep.generation {
                        self.store.start_instance_drain(&inst.id).await?;
                    }
                }
                let prev = self
                    .store
                    .rollback_service(&svc.name, Some(&reason), log_tail.as_deref())
                    .await?;
                let _ = self
                    .store
                    .record_event(
                        "deploy.auto_rollback",
                        Some(&svc.name),
                        Some(&self.config.node_id),
                        None,
                        &format!("Auto-rolled back to {prev} ({reason})"),
                        json!({ "reason": reason, "previous_image": prev }),
                    )
                    .await;
                return Ok(true);
            }
        }

        // Current-generation instances on READY nodes in target_slot.
        let desired_live: Vec<&Instance> = all_live
            .iter()
            .copied()
            .filter(|i| {
                i.slot == target_slot
                    && i.generation == svc.desired_generation
                    && i.config_hash == svc.config_hash
                    && i.status != InstanceStatus::Draining
                    && node_status.get(i.node_id.as_str()) == Some(&NodeStatus::Ready)
            })
            .collect();

        let desired_healthy_count = desired_live
            .iter()
            .filter(|i| i.status == InstanceStatus::Healthy)
            .count() as i32;
        let desired_starting_count = desired_live
            .iter()
            .filter(|i| i.status == InstanceStatus::Starting)
            .count() as i32;

        // 1. Scale up / surge missing desired replicas.
        let missing = svc.replicas - (desired_healthy_count + desired_starting_count);
        // A crash-looping generation would otherwise be replaced every tick, hammering the
        // registry, network setup, and Postgres with no chance of recovery.
        let backoff = if missing > 0 {
            let (failures, since_last) = self
                .store
                .recent_instance_failures(
                    &svc.name,
                    svc.desired_generation,
                    Duration::seconds(CRASH_WINDOW_SECS),
                )
                .await?;
            crash_backoff_remaining(failures, since_last)
        } else {
            None
        };
        if let Some(wait) = backoff {
            tracing::debug!(service = %svc.name, wait_secs = wait, "delaying replacement of crashing instances");
        } else if missing > 0 && self.dependencies_ready(svc, &all_live, snapshot) {
            // Rolling updates surge one instance at a time when existing healthy replicas serve traffic.
            let surge_limit =
                if svc.strategy == DeployStrategy::Rolling && desired_starting_count > 0 {
                    0
                } else if svc.strategy == DeployStrategy::Rolling
                    && all_live.iter().any(|i| i.status == InstanceStatus::Healthy)
                {
                    1
                } else {
                    missing
                };

            let mut existing_nodes_for_svc: HashMap<String, usize> = HashMap::new();
            for inst in &desired_live {
                *existing_nodes_for_svc
                    .entry(inst.node_id.clone())
                    .or_default() += 1;
            }

            for _ in 0..surge_limit {
                if let Some(chosen_node) = choose_node(
                    ready_nodes,
                    &existing_nodes_for_svc,
                    load_by_node,
                    svc.spread_across_nodes,
                ) {
                    let inst = new_instance(
                        &svc.name,
                        &chosen_node,
                        target_slot,
                        svc.desired_generation,
                        &svc.image,
                        &svc.config_hash,
                        &svc.secrets_digest,
                    );
                    self.store.insert_instance(&inst).await?;
                    mutated = true;
                    *existing_nodes_for_svc
                        .entry(chosen_node.clone())
                        .or_default() += 1;
                    *load_by_node.entry(chosen_node.clone()).or_default() += 1;
                    info!(service = %svc.name, instance = %inst.id, node = %chosen_node, slot = %target_slot.as_str(), "scheduled instance");
                }
            }
        }

        // 1b. Rebalance a settled spread service: a node that joined later (such as a
        // replacement for a dead one) would otherwise stay empty until the next deploy. Surge
        // one replica onto the least-used Ready node; the excess scale-down in step 3 then
        // drains one from the busiest node. Waits while anything is starting or draining, so
        // a move finishes before the next one is judged, and never moves a single replica.
        if active_dep.is_none()
            && svc.spread_across_nodes
            && svc.replicas >= 2
            && desired_starting_count == 0
            && desired_healthy_count == svc.replicas
            && all_live.len() == desired_live.len()
        {
            let mut on_node: HashMap<String, usize> =
                ready_nodes.iter().map(|n| (n.id.clone(), 0)).collect();
            for inst in &desired_live {
                *on_node.entry(inst.node_id.clone()).or_default() += 1;
            }
            let most = on_node.values().max().copied().unwrap_or(0);
            let least = on_node.values().min().copied().unwrap_or(0);
            // Rebalancing is optional: after any crash of this generation in the crash
            // window, leave the spread alone rather than risk feeding a crash loop.
            if most >= least + 2
                && self
                    .store
                    .recent_instance_failures(
                        &svc.name,
                        svc.desired_generation,
                        Duration::seconds(CRASH_WINDOW_SECS),
                    )
                    .await?
                    .0
                    == 0
                && let Some(node) = choose_node(ready_nodes, &on_node, load_by_node, true)
            {
                let inst = new_instance(
                    &svc.name,
                    &node,
                    target_slot,
                    svc.desired_generation,
                    &svc.image,
                    &svc.config_hash,
                    &svc.secrets_digest,
                );
                self.store.insert_instance(&inst).await?;
                mutated = true;
                *load_by_node.entry(node.clone()).or_default() += 1;
                info!(service = %svc.name, instance = %inst.id, node = %node, most, least, "rebalancing replica onto under-used node");
            }
        }

        // 2. Blue-green: once all replicas on the inactive target_slot are Healthy, mark AwaitingCutover.
        if let Some(dep) = active_dep
            && svc.strategy == DeployStrategy::BlueGreen
            && target_slot != svc.active_slot
        {
            if desired_healthy_count >= svc.replicas && dep.status == DeploymentStatus::InProgress {
                self.store
                    .update_deployment_status(dep.id, DeploymentStatus::AwaitingCutover, None, None)
                    .await?;
                mutated = true;
                let _ = self
                    .store
                    .record_event(
                        "deploy.awaiting_cutover",
                        Some(&svc.name),
                        Some(&self.config.node_id),
                        None,
                        &format!(
                            "Slot '{}' is healthy ({}/{}); run `cluster rollout {} --promote` to switch traffic",
                            target_slot.as_str(),
                            desired_healthy_count,
                            svc.replicas,
                            svc.name
                        ),
                        json!({ "slot": target_slot.as_str() }),
                    )
                    .await;
            }
            // Keep the live slot at full strength while the new slot waits for cutover: if one
            // of its instances crashes or its node dies, nothing else would replace it and
            // the service could be left with no traffic-serving instance until promotion.
            if self
                .refill_active_slot(svc, dep, &all_live, ready_nodes, node_status, load_by_node)
                .await?
            {
                mutated = true;
            }
            // Do NOT drain active_slot while awaiting cutover!
            return Ok(mutated);
        }

        // 3a. Starting instances of an older generation, config or slot carry no traffic and
        // would otherwise block the rollout from ever completing: drain them right away.
        for inst in all_live.iter().filter(|i| {
            i.status == InstanceStatus::Starting
                && (i.generation != svc.desired_generation
                    || i.config_hash != svc.config_hash
                    || i.slot != target_slot)
        }) {
            self.store.start_instance_drain(&inst.id).await?;
            mutated = true;
            info!(service = %svc.name, instance = %inst.id, "draining outdated starting instance");
        }

        // 3. Drain outdated, excess, or draining-node instances ONLY when enough healthy replacements exist.
        let outdated: Vec<&Instance> = all_live
            .iter()
            .copied()
            .filter(|i| {
                i.status == InstanceStatus::Healthy
                    && (i.generation != svc.desired_generation
                        || i.config_hash != svc.config_hash
                        || i.slot != svc.active_slot
                        || node_status.get(i.node_id.as_str()) == Some(&NodeStatus::Draining))
            })
            .collect();

        let total_healthy = all_live
            .iter()
            .filter(|i| i.status == InstanceStatus::Healthy)
            .count() as i32;

        if !outdated.is_empty() && (total_healthy > svc.replicas || svc.replicas == 0) {
            let drainable = (total_healthy - svc.replicas).max(0) as usize;
            for inst in outdated
                .into_iter()
                .take(drainable.max(usize::from(svc.replicas == 0)))
            {
                self.store.start_instance_drain(&inst.id).await?;
                mutated = true;
                info!(service = %svc.name, instance = %inst.id, "started sequential drain for outdated instance");
            }
        } else if desired_healthy_count > svc.replicas {
            // Scale-down of excess current-gen instances, each from the node holding the most
            // replicas of this service, so a rebalance surge (1b) ends evenly spread.
            let excess = (desired_healthy_count - svc.replicas) as usize;
            let mut on_node: HashMap<&str, usize> = HashMap::new();
            for inst in &desired_live {
                *on_node.entry(inst.node_id.as_str()).or_default() += 1;
            }
            let mut healthy: Vec<&Instance> = desired_live
                .iter()
                .copied()
                .filter(|i| i.status == InstanceStatus::Healthy)
                .collect();
            for _ in 0..excess {
                let Some(pos) =
                    (0..healthy.len()).max_by_key(|&k| on_node[healthy[k].node_id.as_str()])
                else {
                    break;
                };
                let inst = healthy.swap_remove(pos);
                if let Some(count) = on_node.get_mut(inst.node_id.as_str()) {
                    *count -= 1;
                }
                self.store.start_instance_drain(&inst.id).await?;
                mutated = true;
                info!(service = %svc.name, instance = %inst.id, node = %inst.node_id, "draining excess instance");
            }
        }

        // 4. Mark active rolling deployment succeeded once desired replicas are healthy and no outdated remain.
        if let Some(dep) = active_dep
            && dep.status == DeploymentStatus::InProgress
            && desired_healthy_count >= svc.replicas
            && all_live.iter().all(|i| {
                i.generation == svc.desired_generation
                    && i.config_hash == svc.config_hash
                    && i.status == InstanceStatus::Healthy
            })
        {
            self.store
                .update_deployment_status(dep.id, DeploymentStatus::Succeeded, None, None)
                .await?;
            mutated = true;
            let _ = self
                .store
                .record_event(
                    "deploy.succeeded",
                    Some(&svc.name),
                    Some(&self.config.node_id),
                    None,
                    &format!("Deployment #{} ({}) is healthy", dep.id, dep.to_image),
                    json!({ "deployment_id": dep.id, "image": dep.to_image }),
                )
                .await;
        }

        Ok(mutated)
    }

    /// Whether every `depends_on` service has a healthy instance. Only gates a service
    /// that has no healthy instance itself (first start or full recovery), so existing
    /// replicas are never held back. Dependencies that are unknown or scaled to zero
    /// never block.
    fn dependencies_ready(
        &self,
        svc: &Service,
        all_live: &[&Instance],
        snapshot: &ClusterSnapshot,
    ) -> bool {
        if svc.depends_on.is_empty() || all_live.iter().any(|i| i.status == InstanceStatus::Healthy)
        {
            return true;
        }
        svc.depends_on.iter().all(|dep| {
            let wanted = snapshot
                .services
                .iter()
                .find(|s| &s.name == dep)
                .is_some_and(|s| s.replicas > 0);
            !wanted
                || snapshot
                    .instances
                    .iter()
                    .any(|i| &i.service_name == dep && i.status == InstanceStatus::Healthy)
        })
    }

    /// Whether replacing failed instances of `generation` must wait (see
    /// `crash_backoff_remaining`).
    async fn in_crash_backoff(&self, service: &str, generation: i64) -> anyhow::Result<bool> {
        let (failures, since_last) = self
            .store
            .recent_instance_failures(service, generation, Duration::seconds(CRASH_WINDOW_SECS))
            .await?;
        Ok(crash_backoff_remaining(failures, since_last).is_some())
    }

    /// Blue-green: while a deployment waits on its inactive slot, replaces missing
    /// instances of the live (active) slot with the image they were running.
    async fn refill_active_slot(
        &self,
        svc: &Service,
        dep: &cluster_core::Deployment,
        all_live: &[&Instance],
        ready_nodes: &[&Node],
        node_status: &HashMap<&str, NodeStatus>,
        load_by_node: &mut HashMap<String, usize>,
    ) -> anyhow::Result<bool> {
        let serving: Vec<&Instance> = all_live
            .iter()
            .copied()
            .filter(|i| {
                i.slot == svc.active_slot
                    && i.status != InstanceStatus::Draining
                    && node_status.get(i.node_id.as_str()) == Some(&NodeStatus::Ready)
            })
            .collect();
        let missing = svc.replicas - serving.len() as i32;
        if missing <= 0 {
            return Ok(false);
        }
        // Containers start from the current service config with the instance's image, so a
        // copy only matches the instances it replaces when the deployment changed the image
        // alone. Copy a surviving instance when its config hash proves that; with none left,
        // fall back to the deployment's source image.
        let hash_with_current_config = |image: &str| {
            compute_config_hash(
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
            )
        };
        let (image, generation, config_hash, secrets_digest) = match serving.first() {
            Some(t) if t.config_hash == hash_with_current_config(&t.image) => (
                t.image.clone(),
                t.generation,
                t.config_hash.clone(),
                t.secrets_digest.clone(),
            ),
            Some(_) => return Ok(false),
            None => match &dep.from_image {
                Some(from) => (
                    from.clone(),
                    dep.generation - 1,
                    hash_with_current_config(from),
                    svc.secrets_digest.clone(),
                ),
                None => return Ok(false),
            },
        };
        // Replacements that keep crashing back off like any other crash loop.
        if self.in_crash_backoff(&svc.name, generation).await? {
            return Ok(false);
        }
        let mut on_node: HashMap<String, usize> = HashMap::new();
        for inst in &serving {
            *on_node.entry(inst.node_id.clone()).or_default() += 1;
        }
        let mut mutated = false;
        for _ in 0..missing {
            let Some(node) =
                choose_node(ready_nodes, &on_node, load_by_node, svc.spread_across_nodes)
            else {
                break;
            };
            let inst = new_instance(
                &svc.name,
                &node,
                svc.active_slot,
                generation,
                &image,
                &config_hash,
                &secrets_digest,
            );
            self.store.insert_instance(&inst).await?;
            *on_node.entry(node.clone()).or_default() += 1;
            *load_by_node.entry(node.clone()).or_default() += 1;
            mutated = true;
            warn!(service = %svc.name, instance = %inst.id, node = %node, slot = %svc.active_slot.as_str(), "replaced a missing live-slot instance during blue-green rollout");
        }
        Ok(mutated)
    }

    async fn reconcile_local_instances(&self, snapshot: &ClusterSnapshot) -> anyhow::Result<bool> {
        let services_by_name: HashMap<&str, &Service> = snapshot
            .services
            .iter()
            .map(|s| (s.name.as_str(), s))
            .collect();

        // Track every container_id that is genuinely live on this node (including containers
        // spawned during this tick) so orphan cleanup never touches a freshly started container.
        let mut live_cids: HashSet<String> = snapshot
            .instances
            .iter()
            .filter(|i| i.node_id == self.config.node_id && i.status.is_live())
            .filter_map(|i| i.container_id.clone())
            .collect();

        let mut mutated = false;
        let mut instance_ended = false;
        for inst in snapshot
            .instances
            .iter()
            .filter(|i| i.node_id == self.config.node_id && i.status.is_live())
        {
            let Some(&svc) = services_by_name.get(inst.service_name.as_str()) else {
                continue;
            };

            match inst.status {
                InstanceStatus::Starting => {
                    match self
                        .reconcile_starting_instance(svc, inst, &snapshot.services)
                        .await?
                    {
                        StartOutcome::Live(cid) => {
                            mutated = true;
                            live_cids.insert(cid);
                        }
                        StartOutcome::Pending => {}
                        StartOutcome::Failed => {
                            mutated = true;
                            instance_ended = true;
                            if let Some(cid) = &inst.container_id {
                                live_cids.remove(cid);
                            }
                        }
                    }
                }
                InstanceStatus::Healthy => {
                    if !self.reconcile_healthy_instance(inst).await? {
                        mutated = true;
                        instance_ended = true;
                        if let Some(cid) = &inst.container_id {
                            live_cids.remove(cid);
                        }
                    }
                }
                InstanceStatus::Draining => {
                    if self.reconcile_draining_instance(svc, inst).await? {
                        mutated = true;
                        instance_ended = true;
                        if let Some(cid) = &inst.container_id {
                            live_cids.remove(cid);
                        }
                    }
                }
                InstanceStatus::Stopped | InstanceStatus::Failed => {}
            }
        }

        // Sweep stopped/orphaned local containers on boot, whenever an instance exits, or every 30s
        // (avoids forking `runc list` every second on idle nodes).
        let should_sweep = instance_ended || {
            let mut last = self.last_orphan_sweep.lock().unwrap();
            let due = last.is_none_or(|t| t.elapsed() >= std::time::Duration::from_secs(30));
            if due {
                *last = Some(Instant::now());
            }
            due
        };
        if should_sweep {
            if let Ok(pruned) = self.runtime.cleanup_orphans(&live_cids).await
                && pruned > 0
            {
                info!(pruned, "cleaned up orphaned/stopped local containers");
            }
            // Instances the leader failed while this node was unreachable never pass through
            // this node's stop path, so drop their credential grants here.
            let live_ids: HashSet<&str> = snapshot
                .instances
                .iter()
                .filter(|i| i.node_id == self.config.node_id && i.status.is_live())
                .map(|i| i.id.as_str())
                .collect();
            self.instance_iam_tokens
                .lock()
                .unwrap()
                .retain(|id, _| live_ids.contains(id.as_str()));
            self.iam.retain_instances(|id| live_ids.contains(id));
        }
        Ok(mutated)
    }

    /// Reconciles a `Starting` instance: pulls its image in the background, starts the
    /// container, then probes it until healthy or until `deploy_timeout_seconds` passes.
    async fn reconcile_starting_instance(
        &self,
        svc: &Service,
        inst: &Instance,
        all_services: &[Service],
    ) -> anyhow::Result<StartOutcome> {
        // Step A: Start container if not created yet.
        let (container_id, host_port) = match &inst.container_id {
            Some(cid) => (cid.clone(), inst.host_port),
            None => {
                match self.poll_image_pull(&inst.image).await {
                    None => return Ok(StartOutcome::Pending),
                    Some(Ok(())) => {}
                    Some(Err(err)) => {
                        error!(service = %svc.name, instance = %inst.id, error = %err, "image pull failed");
                        self.store
                            .finish_instance(
                                &inst.id,
                                InstanceStatus::Failed,
                                Some("image_pull_failed"),
                                None,
                                Some(&err),
                            )
                            .await?;
                        return Ok(StartOutcome::Failed);
                    }
                }

                // Auto-inject cluster-wide service discovery defaults first (`CLUSTER_SERVICE_<NAME>_URL`
                // and `/etc/hosts` entries for every HTTP service), then secrets, then explicit `svc.env`
                // overrides so secrets and manifest flags always win.
                let (extra_hosts, mut env) =
                    build_service_discovery(all_services, self.internal_proxy_ip());
                if !svc.secret_refs.is_empty() {
                    match self.secrets.resolve(&svc.secret_refs).await {
                        Ok(resolved) => {
                            for (k, v) in resolved.env {
                                env.insert(k, v);
                            }
                        }
                        Err(err) => {
                            error!(service = %svc.name, error = %err, "failed to resolve secrets");
                            self.store
                                .finish_instance(
                                    &inst.id,
                                    InstanceStatus::Failed,
                                    Some("secrets_error"),
                                    None,
                                    Some(&err.to_string()),
                                )
                                .await?;
                            return Ok(StartOutcome::Failed);
                        }
                    }
                }
                for (k, v) in &svc.env {
                    env.insert(k.clone(), v.clone());
                }

                // Inject ECS-style per-container AWS STS credential URL if service has an IAM role.
                // Uses 169.254.170.2 (the official AWS-SDK-allowlisted ECS credential link-local IP)
                // and disables EC2 IMDS fallback so containers only ever see their scoped role.
                if let Some(role_arn) = &svc.iam_role_arn {
                    let token = self
                        .iam
                        .issue_token_for_instance(&inst.id, &svc.name, role_arn);
                    crate::iam::insert_container_credentials_env(
                        &mut env,
                        self.config.iam_broker_port,
                        &token,
                    );
                    self.instance_iam_tokens
                        .lock()
                        .unwrap()
                        .insert(inst.id.clone(), token);
                }

                let scratch_dir = svc
                    .scratch_mb
                    .map(|_| format!("{}/{}", self.config.scratch_root, inst.id));

                let spec = ContainerSpec {
                    instance_id: inst.id.clone(),
                    service_name: svc.name.clone(),
                    image: inst.image.clone(),
                    command: svc.command.clone(),
                    env,
                    container_port: svc.container_port,
                    bind_ip: self.config.vpc_ip.clone(),
                    memory_mb: svc.memory_mb,
                    cpu_weight: svc.cpu_weight,
                    scratch_dir,
                    extra_hosts,
                };

                match self.runtime.start_container(&spec).await {
                    Ok(started) => {
                        let recorded = match self
                            .store
                            .update_instance_running(
                                &inst.id,
                                &started.container_id,
                                started.host_port,
                                InstanceStatus::Starting,
                            )
                            .await
                        {
                            Ok(recorded) => recorded,
                            Err(err) => {
                                // Without a recorded container_id the next tick would start a
                                // second container, so don't leave this one running.
                                let _ =
                                    self.runtime.stop_and_remove(&started.container_id, 1).await;
                                self.cleanup_instance_local_state(&inst.id);
                                return Err(err);
                            }
                        };
                        if !recorded {
                            // The leader drained or failed this instance while we were pulling
                            // and starting it; nothing will ever route to or stop this container.
                            info!(service = %svc.name, instance = %inst.id, "instance ended while starting; removing its container");
                            let _ = self.runtime.stop_and_remove(&started.container_id, 1).await;
                            self.cleanup_instance_local_state(&inst.id);
                            return Ok(StartOutcome::Failed);
                        }
                        (started.container_id, started.host_port)
                    }
                    Err(err) => {
                        self.cleanup_instance_local_state(&inst.id);
                        self.store
                            .finish_instance(
                                &inst.id,
                                InstanceStatus::Failed,
                                Some("start_failed"),
                                None,
                                Some(&err.to_string()),
                            )
                            .await?;
                        return Ok(StartOutcome::Failed);
                    }
                }
            }
        };

        // Step B: Verify container didn't immediately crash/OOM.
        let inspected = self.runtime.inspect_container(&container_id).await?;
        if !inspected.running {
            let reason = if inspected.oom_killed {
                "oom_killed"
            } else {
                "exit_code"
            };
            self.fail_local_instance(
                inst,
                &container_id,
                reason,
                inspected.exit_code,
                &format!(
                    "Instance failed during startup ({reason}, exit {:?})",
                    inspected.exit_code
                ),
            )
            .await?;
            return Ok(StartOutcome::Failed);
        }

        // Step C: Run HTTP readiness probe if configured.
        let healthy = match (&svc.health_path, host_port) {
            (Some(path), Some(port)) if !self.config.skip_http_health_probe => {
                let url = format!("http://{}:{}{}", self.config.vpc_ip, port, path);
                match self.http.get(&url).send().await {
                    Ok(resp) => resp.status().is_success(),
                    Err(_) => false,
                }
            }
            _ => true,
        };

        if healthy {
            // `false` means the leader already moved this instance on (e.g. to draining);
            // the container keeps running and the drain path stops it.
            if self
                .store
                .update_instance_running(
                    &inst.id,
                    &container_id,
                    host_port,
                    InstanceStatus::Healthy,
                )
                .await?
            {
                info!(service = %svc.name, instance = %inst.id, port = ?host_port, "instance marked healthy");
            }
            return Ok(StartOutcome::Live(container_id));
        }

        // A container that never passes its health check would otherwise stay `starting`
        // forever and block the rolling surge. `updated_at` was set when it started.
        let probing_for = Utc::now() - inst.updated_at;
        if inst.container_id.is_some()
            && probing_for > Duration::seconds(i64::from(svc.deploy_timeout_seconds))
        {
            self.fail_local_instance(
                inst,
                &container_id,
                "health_check_failed",
                None,
                &format!(
                    "Instance did not pass its health check within {}s",
                    svc.deploy_timeout_seconds
                ),
            )
            .await?;
            return Ok(StartOutcome::Failed);
        }
        Ok(StartOutcome::Live(container_id))
    }

    /// Returns `true` if the container is still running, or `false` if it crashed and was removed.
    async fn reconcile_healthy_instance(&self, inst: &Instance) -> anyhow::Result<bool> {
        let Some(cid) = &inst.container_id else {
            return Ok(true);
        };
        let inspected = match self.runtime.inspect_container(cid).await {
            Ok(v) => v,
            Err(_) => return Ok(true),
        };
        if inspected.running {
            return Ok(true);
        }
        let reason = if inspected.oom_killed {
            "oom_killed"
        } else {
            "exit_code"
        };
        self.fail_local_instance(
            inst,
            cid,
            reason,
            inspected.exit_code,
            &format!(
                "Running instance exited unexpectedly ({reason}, exit {:?})",
                inspected.exit_code
            ),
        )
        .await?;
        Ok(false)
    }

    /// Saves the log tail of a failed container, removes it with its IAM grant and scratch
    /// directory, marks the instance failed, and records an event.
    async fn fail_local_instance(
        &self,
        inst: &Instance,
        container_id: &str,
        reason: &str,
        exit_code: Option<i32>,
        message: &str,
    ) -> anyhow::Result<()> {
        let tail = self.runtime.tail_logs(container_id, 50).await.ok();
        let _ = self.runtime.stop_and_remove(container_id, 1).await;
        self.cleanup_instance_local_state(&inst.id);
        self.store
            .finish_instance(
                &inst.id,
                InstanceStatus::Failed,
                Some(reason),
                exit_code,
                tail.as_deref(),
            )
            .await?;
        let kind = match reason {
            "oom_killed" => "instance.oom",
            "health_check_failed" => "instance.unhealthy",
            _ => "instance.crashed",
        };
        let _ = self
            .store
            .record_event(
                kind,
                Some(&inst.service_name),
                Some(&self.config.node_id),
                Some(&inst.id),
                message,
                json!({ "exit_code": exit_code, "reason": reason }),
            )
            .await;
        Ok(())
    }

    /// Strictly sequential drain-before-SIGTERM:
    /// Only sends SIGTERM once `drain_started_at` is at least `min_drain_propagation_ms`
    /// (and up to `svc.drain_seconds`) old so every Pingora proxy has already removed
    /// this instance from active traffic pools. Returns `true` once stopped and removed.
    async fn reconcile_draining_instance(
        &self,
        svc: &Service,
        inst: &Instance,
    ) -> anyhow::Result<bool> {
        let drain_started = inst.drain_started_at.unwrap_or(inst.updated_at);
        let required_wait = Duration::milliseconds(
            self.config
                .min_drain_propagation_ms
                .max(i64::from(svc.drain_seconds) * 1000),
        );
        if Utc::now() - drain_started < required_wait {
            return Ok(false);
        }
        if !self.stopping.lock().unwrap().insert(inst.id.clone()) {
            return Ok(false);
        }

        // SIGTERM plus the grace period can take `drain_seconds`; run it in the background
        // so this node keeps refreshing routes and probing instances meanwhile. Its IAM
        // grant outlives SIGTERM so the app can still use AWS while shutting down.
        let runtime = self.runtime.clone();
        let store = self.store.clone();
        let iam = self.iam.clone();
        let stopping = self.stopping.clone();
        let token = self.instance_iam_tokens.lock().unwrap().remove(&inst.id);
        let scratch = format!("{}/{}", self.config.scratch_root, inst.id);
        let grace = i64::from(svc.drain_seconds).max(1);
        let (cid, id, service) = (inst.container_id.clone(), inst.id.clone(), svc.name.clone());
        tokio::spawn(async move {
            if let Some(cid) = &cid {
                let _ = runtime.stop_and_remove(cid, grace).await;
            }
            if let Some(token) = token {
                iam.revoke_token(&token);
            }
            iam.revoke_by_instance(&id);
            let _ = tokio::fs::remove_dir_all(&scratch).await;
            match store
                .finish_instance(&id, InstanceStatus::Stopped, Some("drained"), Some(0), None)
                .await
            {
                Ok(()) => {
                    info!(service = %service, instance = %id, "finished sequential drain and stopped container")
                }
                Err(err) => {
                    warn!(instance = %id, error = %err, "failed to record drained instance")
                }
            }
            stopping.lock().unwrap().remove(&id);
        });
        Ok(false)
    }

    /// Revokes the instance's IAM grant and deletes its scratch dir once its container is gone.
    fn cleanup_instance_local_state(&self, instance_id: &str) {
        if let Some(token) = self.instance_iam_tokens.lock().unwrap().remove(instance_id) {
            self.iam.revoke_token(&token);
        }
        // Also revoke any persisted grant for this instance_id across agent restarts.
        self.iam.revoke_by_instance(instance_id);
        let _ = std::fs::remove_dir_all(format!("{}/{}", self.config.scratch_root, instance_id));
    }
}

fn new_instance(
    service_name: &str,
    node_id: &str,
    slot: cluster_core::Slot,
    generation: i64,
    image: &str,
    config_hash: &str,
    secrets_digest: &str,
) -> Instance {
    Instance {
        id: uuid::Uuid::new_v4().to_string(),
        service_name: service_name.to_string(),
        node_id: node_id.to_string(),
        slot,
        generation,
        image: image.to_string(),
        config_hash: config_hash.to_string(),
        secrets_digest: secrets_digest.to_string(),
        host_port: None,
        container_id: None,
        status: InstanceStatus::Starting,
        exit_reason: None,
        exit_code: None,
        log_tail: None,
        drain_started_at: None,
        started_at: Utc::now(),
        updated_at: Utc::now(),
    }
}

fn choose_node(
    ready_nodes: &[&Node],
    existing_for_svc: &HashMap<String, usize>,
    load_by_node: &HashMap<String, usize>,
    spread: bool,
) -> Option<String> {
    ready_nodes
        .iter()
        .min_by_key(|n| {
            let svc_count = if spread {
                *existing_for_svc.get(&n.id).unwrap_or(&0)
            } else {
                0
            };
            let total_load = *load_by_node.get(&n.id).unwrap_or(&0);
            (svc_count, total_load, n.id.as_str())
        })
        .map(|n| n.id.clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cluster_core::{DeployStrategy, Slot};

    fn dummy_service(name: &str, container_port: Option<i32>) -> Service {
        let now = Utc::now();
        Service {
            name: name.to_string(),
            image: "ghcr.io/example/app:latest".to_string(),
            previous_image: None,
            replicas: 1,
            strategy: DeployStrategy::Rolling,
            active_slot: Slot::Blue,
            container_port,
            health_path: None,
            drain_seconds: 10,
            deploy_timeout_seconds: 60,
            spread_across_nodes: true,
            cpu_weight: 100,
            memory_mb: 256,
            scratch_mb: None,
            iam_role_arn: None,
            depends_on: vec![],
            command: vec![],
            env: BTreeMap::new(),
            secret_refs: vec![],
            secrets_digest: String::new(),
            config_hash: "h".to_string(),
            desired_generation: 1,
            updated_at: now,
        }
    }

    #[test]
    fn builds_cluster_internal_hosts_and_env_urls_for_http_services_only() {
        let services = vec![
            dummy_service("caper-api", Some(8080)),
            dummy_service("bg-worker", None),
            dummy_service("captures-api", Some(3000)),
        ];
        let (hosts, env) = build_service_discovery(&services, "10.88.0.1");
        assert_eq!(
            hosts,
            vec![
                "caper-api:10.88.0.1",
                "caper-api.cluster.internal:10.88.0.1",
                "captures-api:10.88.0.1",
                "captures-api.cluster.internal:10.88.0.1",
            ]
        );
        assert_eq!(
            env.get("CLUSTER_SERVICE_CAPER_API_URL").map(String::as_str),
            Some("http://caper-api.cluster.internal:8080")
        );
        assert_eq!(
            env.get("CLUSTER_SERVICE_CAPTURES_API_URL")
                .map(String::as_str),
            Some("http://captures-api.cluster.internal:8080")
        );
        assert!(!env.contains_key("CLUSTER_SERVICE_BG_WORKER_URL"));
    }
}
