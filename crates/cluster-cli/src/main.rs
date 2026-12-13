use anyhow::{Context, anyhow};
use chrono::Utc;
use clap::{Parser, Subcommand};
use cluster_agent::admin::CfAccessConfig;
use cluster_agent::iam::LocalIamBroker;
use cluster_agent::reconciler::AgentConfig;
use cluster_agent::secrets::{AwsSecretsProvider, MemorySecretsProvider, SecretProvider};
use cluster_agent::{DaemonOptions, run_daemon};
use cluster_core::{
    ClusterManifest, DeployStrategy, DeploymentStatus, InstanceStatus, NodeStatus, Slot, Store,
};
use cluster_runtime::{BollardRuntime, ContainerRuntime, MemoryRuntime, OciRuntime};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "cluster",
    version,
    about = "Lean Rust container orchestrator and Pingora edge proxy backed by Postgres"
)]
struct Cli {
    /// Postgres connection URL (e.g. PlanetScale Postgres)
    #[arg(long, env = "DATABASE_URL", hide_env_values = true, global = true)]
    database_url: Option<String>,

    /// Postgres schema for cluster tables (default: `public`, matching dedicated databases;
    /// pass e.g. `--schema cluster` only when sharing a database with another app)
    #[arg(
        long,
        env = "CLUSTER_DB_SCHEMA",
        default_value = "public",
        global = true
    )]
    schema: String,

    /// Optional bearer token for node admin API calls (logs, exec, secrets sync)
    #[arg(
        long,
        env = "CLUSTER_ADMIN_TOKEN",
        hide_env_values = true,
        global = true
    )]
    admin_token: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Parser)]
struct JoinArgs {
    #[arg(long, env = "CLUSTER_NODE_ID")]
    node_id: String,
    #[arg(long, env = "CLUSTER_VPC_IP", default_value = "127.0.0.1")]
    vpc_ip: String,
    #[arg(long, env = "CLUSTER_TAILSCALE_IP")]
    tailscale_ip: Option<String>,
    #[arg(long, env = "CLUSTER_AZ", default_value = "local")]
    az: String,
    /// Pingora proxy listen addresses (e.g. 127.0.0.1:8080 for cloudflared)
    #[arg(long = "proxy-bind", default_values_t = vec!["127.0.0.1:8080".to_string()])]
    proxy_binds: Vec<String>,
    #[arg(long, default_value = "0.0.0.0:9443")]
    admin_bind: String,
    #[arg(long, default_value_t = 9443)]
    admin_port: i32,
    #[arg(long, default_value_t = 9444)]
    iam_broker_port: i32,
    #[arg(long)]
    socket: Option<String>,
    /// Container runtime backend: `auto` (prefers daemonless OCI/runc), `oci`, or `docker`
    #[arg(long, env = "CLUSTER_RUNTIME", default_value = "auto")]
    runtime: String,
    /// Storage root for daemonless OCI images, layers, and container bundles
    #[arg(long, default_value = "/var/lib/cluster/oci")]
    oci_root: String,
    #[arg(long, default_value = "/var/lib/cluster/snapshot.json")]
    cache_path: String,
    #[arg(long, default_value = "/var/tmp/cluster-scratch")]
    scratch_root: String,
    #[arg(long, env = "AXIOM_TOKEN", hide_env_values = true)]
    axiom_token: Option<String>,
    #[arg(long, env = "AXIOM_DATASET")]
    axiom_dataset: Option<String>,
    /// Allowed email for Cloudflare Access Admin UI auth (requires loopback admin_bind + aud)
    #[arg(long, env = "CLUSTER_UI_CF_ACCESS_EMAIL")]
    ui_cf_access_email: Option<String>,
    /// Cloudflare Access application AUD tag for Admin UI auth
    #[arg(long, env = "CLUSTER_UI_CF_ACCESS_AUD")]
    ui_cf_access_aud: Option<String>,
    /// Cloudflare Access team domain (e.g. `myteam.cloudflareaccess.com`); when set, only
    /// Admin UI tokens issued by this team are accepted
    #[arg(long, env = "CLUSTER_UI_CF_ACCESS_TEAM")]
    ui_cf_access_team: Option<String>,
    /// Secret that enables `X-Cluster-Slot` blue-green previews: requests must also send it
    /// as `X-Cluster-Preview-Token`. Without it, previews are off
    #[arg(long, env = "CLUSTER_PREVIEW_TOKEN", hide_env_values = true)]
    preview_token: Option<String>,
    /// Use in-memory mock runtime & secrets (for local dry runs without Podman/AWS)
    #[arg(long)]
    dev_memory: bool,
    /// Print a systemd unit file for this node instead of starting immediately
    #[arg(long)]
    print_systemd: bool,
}

#[derive(Subcommand)]
enum Commands {
    /// Initialize database schema and print node join instructions
    Init,

    /// Join this machine as a cluster node and run the agent + Pingora proxy
    Join(Box<JoinArgs>),

    /// Overview of cluster nodes, services, slots, and health
    Status,

    /// List all registered nodes and their heartbeats
    Nodes,

    /// Live CPU and memory of every node and the instances running on it
    Top {
        /// Only show this node
        #[arg(long)]
        node: Option<String>,
    },

    /// Apply a declarative cluster.toml manifest in depends_on order
    Apply {
        file: PathBuf,
        #[arg(long)]
        wait: bool,
    },

    /// Deploy a new image for a service
    Deploy {
        service: String,
        #[arg(long)]
        image: String,
        #[arg(long, value_parser = parse_strategy)]
        strategy: Option<DeployStrategy>,
        #[arg(long)]
        wait: bool,
    },

    /// Inspect rollout progress, adjust canary weight, or promote blue-green cutover
    Rollout {
        service: String,
        /// Atomically promote the inactive blue/green slot to 100% traffic
        #[arg(long)]
        promote: bool,
        /// Set green traffic percentage (0..=100) for canary testing
        #[arg(long)]
        weight_green: Option<i16>,
    },

    /// Roll back a service to its previous healthy image
    Rollback {
        service: String,
        #[arg(long)]
        wait: bool,
    },

    /// Trigger a zero-downtime rolling restart of a service
    Restart {
        service: String,
        #[arg(long)]
        wait: bool,
    },

    /// Scale a service to a specific replica count
    Scale { service: String, replicas: i32 },

    /// Fetch or stream logs for a service instance
    Logs {
        service: String,
        #[arg(long)]
        instance: Option<String>,
        #[arg(short, long)]
        follow: bool,
        #[arg(long, default_value_t = 100)]
        tail: usize,
    },

    /// Open an interactive command session inside a running service instance
    Exec {
        service: String,
        #[arg(long)]
        instance: Option<String>,
        #[arg(last = true, default_values_t = vec!["/bin/sh".to_string()])]
        cmd: Vec<String>,
    },

    /// Detailed view of a service, its config hash, instances, failure logs, routes, and deploys
    Inspect { service: String },

    /// Show persistent cluster audit and lifecycle events
    Events {
        #[arg(long)]
        service: Option<String>,
        #[arg(long, default_value_t = 30)]
        limit: i64,
    },

    /// Manage AWS Secrets Manager synchronization
    Secrets {
        #[command(subcommand)]
        action: SecretsAction,
    },

    /// Manage scheduled CronJobs
    Cron {
        #[command(subcommand)]
        action: CronAction,
    },

    /// Gracefully shift workloads off a node before maintenance or replacement
    Drain {
        node: String,
        /// Wait until the node runs no live instances or cron runs
        #[arg(long)]
        wait: bool,
        /// Seconds `--wait` waits before failing
        #[arg(long, default_value_t = 900, requires = "wait")]
        timeout: u64,
    },

    /// Return a draining node to service so the leader schedules onto it again
    Undrain { node: String },

    /// Remove a drained or offline node from the cluster
    Remove { node: String },

    /// Upgrade the local cluster binary safely
    Upgrade {
        /// Path to the newly compiled `cluster` binary to install
        #[arg(long)]
        binary: Option<PathBuf>,
        /// Target path to replace (defaults to current executable)
        #[arg(long)]
        target: Option<PathBuf>,
        /// Restart systemd unit `cluster-agent.service` after replacing binary
        #[arg(long)]
        restart_service: bool,
    },
}

#[derive(Subcommand)]
enum SecretsAction {
    /// Immediately check AWS Secrets Manager VersionIds and roll changed services
    Sync { service: Option<String> },
    /// Show current secrets digest per service
    Status,
}

#[derive(Subcommand)]
enum CronAction {
    List,
    Run {
        name: String,
    },
    Suspend {
        name: String,
    },
    Resume {
        name: String,
    },
    History {
        name: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: i64,
    },
}

fn parse_strategy(s: &str) -> Result<DeployStrategy, String> {
    DeployStrategy::parse(s).ok_or_else(|| "expected 'rolling' or 'blue-green'".to_string())
}

fn main() -> anyhow::Result<()> {
    // Strip `PGSSLROOTCERT=system` before spawning Tokio threads: libpq/psql accepts
    // "system", whereas sqlx reads PGSSLROOTCERT from the environment and tries to open
    // a literal file named "system".
    if std::env::var("PGSSLROOTCERT").is_ok_and(|v| v.eq_ignore_ascii_case("system")) {
        // SAFETY: Called at process startup before spawning any background threads.
        unsafe {
            std::env::remove_var("PGSSLROOTCERT");
        }
    }

    // Take systemd's listening sockets (and clear `LISTEN_*`) before Tokio starts threads.
    let inherited_listeners = cluster_agent::take_systemd_listeners();

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async_main(inherited_listeners))
}

async fn async_main(inherited_listeners: Vec<std::net::TcpListener>) -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Upgrade {
            binary,
            target,
            restart_service,
        } => {
            cmd_upgrade(binary, target, restart_service)?;
            return Ok(());
        }
        Commands::Join(args) => {
            let JoinArgs {
                node_id,
                vpc_ip,
                tailscale_ip,
                az,
                proxy_binds,
                admin_bind,
                admin_port,
                iam_broker_port,
                socket,
                runtime: runtime_mode,
                oci_root,
                cache_path,
                scratch_root,
                axiom_token,
                axiom_dataset,
                ui_cf_access_email,
                ui_cf_access_aud,
                ui_cf_access_team,
                preview_token,
                dev_memory,
                print_systemd,
            } = *args;
            if print_systemd {
                print_systemd_unit(
                    &node_id,
                    &vpc_ip,
                    tailscale_ip.as_deref(),
                    &az,
                    &proxy_binds,
                    &admin_bind,
                    iam_broker_port,
                );
                return Ok(());
            }
            let db_url = require_db_url(cli.database_url)?;
            let store = Store::connect_with_schema(&db_url, Some(&cli.schema)).await?;
            // Apply only migrations this binary adds (none on most restarts), without
            // advisory locks through PgBouncer transaction pooling (port 6432).
            store.migrate_if_pending().await?;

            let (runtime, secrets, iam): (
                Arc<dyn ContainerRuntime>,
                Arc<dyn SecretProvider>,
                LocalIamBroker,
            ) = if dev_memory {
                (
                    Arc::new(MemoryRuntime::new()),
                    Arc::new(MemorySecretsProvider::new()),
                    LocalIamBroker::new(None),
                )
            } else {
                let rt: Arc<dyn ContainerRuntime> = match runtime_mode.as_str() {
                    "oci" => {
                        let bin = OciRuntime::find_oci_binary().ok_or_else(|| {
                            anyhow!(
                                "--runtime oci requested but neither `crun` nor `runc` was found"
                            )
                        })?;
                        Arc::new(OciRuntime::new(&oci_root, bin)?)
                    }
                    "docker" | "podman" => {
                        let b = match socket {
                            Some(p) => BollardRuntime::connect_socket(&p)?,
                            None => BollardRuntime::connect_default()?,
                        };
                        Arc::new(b)
                    }
                    _ => {
                        if let Some(p) = socket {
                            Arc::new(BollardRuntime::connect_socket(&p)?)
                        } else if let Some(bin) = OciRuntime::find_oci_binary() {
                            Arc::new(OciRuntime::new(&oci_root, bin)?)
                        } else {
                            Arc::new(BollardRuntime::connect_default()?)
                        }
                    }
                };
                let iam_state_path = std::path::Path::new(&cache_path)
                    .parent()
                    .unwrap_or_else(|| std::path::Path::new("/var/lib/cluster"))
                    .join("iam-grants.json");
                (
                    rt,
                    Arc::new(AwsSecretsProvider::from_env().await),
                    LocalIamBroker::from_env_with_state_path(iam_state_path).await,
                )
            };

            let ui_cf_access = match (ui_cf_access_email, ui_cf_access_aud) {
                (Some(email), Some(aud)) if !email.trim().is_empty() && !aud.trim().is_empty() => {
                    Some(CfAccessConfig::new(
                        email.trim().to_string(),
                        aud.trim().to_string(),
                        ui_cf_access_team,
                    ))
                }
                _ => None,
            };

            let opts = DaemonOptions {
                agent_config: AgentConfig {
                    node_id,
                    vpc_ip,
                    tailscale_ip,
                    admin_port,
                    iam_broker_port,
                    az,
                    scratch_root,
                    cache_path,
                    skip_http_health_probe: dev_memory,
                    ..Default::default()
                },
                proxy_binds,
                admin_bind,
                admin_token: cli.admin_token,
                ui_cf_access,
                preview_token: preview_token.filter(|t| !t.is_empty()),
                axiom_token,
                axiom_dataset,
                inherited_listeners,
            };
            run_daemon(opts, store, runtime, secrets, iam).await?;
            return Ok(());
        }
        other => {
            let db_url = require_db_url(cli.database_url)?;
            if matches!(other, Commands::Init) && Store::ensure_database_exists(&db_url).await? {
                println!("Created Postgres database automatically.");
            }
            // One-shot CLI commands only need a single Postgres connection so they
            // never compete with agents or apps on small connection limits.
            let store = Store::connect_with_options(&db_url, Some(&cli.schema), 1).await?;
            // A newer CLI may write columns the agents haven't migrated in yet.
            if !matches!(other, Commands::Init) {
                store.migrate_if_pending().await?;
            }
            dispatch_db_command(other, &store, cli.admin_token.as_deref()).await?;
        }
    }

    Ok(())
}

/// Whether `node` is this machine: one of its addresses can be bound locally.
fn is_local_node(node: &cluster_core::Node) -> bool {
    std::iter::once(node.vpc_ip.as_str())
        .chain(node.tailscale_ip.as_deref())
        .filter_map(|ip| ip.parse::<std::net::IpAddr>().ok())
        .any(|ip| !ip.is_unspecified() && std::net::UdpSocket::bind((ip, 0)).is_ok())
}

/// Host for `node`'s admin API. The node running this CLI is reached over loopback, which
/// works with `--admin-bind 127.0.0.1:…` and needs no `CLUSTER_ADMIN_TOKEN`.
fn admin_host(node: &cluster_core::Node) -> String {
    if is_local_node(node) {
        "127.0.0.1".to_string()
    } else {
        node.tailscale_ip
            .clone()
            .unwrap_or_else(|| node.vpc_ip.clone())
    }
}

fn admin_base_url(node: &cluster_core::Node) -> String {
    format!("http://{}:{}", admin_host(node), node.admin_port)
}

/// Picks the node for an admin action any node can serve: this machine when it is a ready
/// node, then `preferred`, then any ready node.
fn pick_action_node<'a>(
    nodes: &'a [cluster_core::Node],
    preferred: Option<&str>,
) -> Option<&'a cluster_core::Node> {
    let ready = || nodes.iter().filter(|n| n.status == NodeStatus::Ready);
    ready()
        .find(|n| is_local_node(n))
        .or_else(|| ready().find(|n| preferred == Some(n.id.as_str())))
        .or_else(|| ready().next())
}

/// Turns a non-success admin API response into an error that says how to fix auth.
async fn admin_response(
    resp: reqwest::Response,
    admin_token: Option<&str>,
) -> anyhow::Result<reqwest::Response> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let url = resp.url().clone();
    if status == reqwest::StatusCode::UNAUTHORIZED {
        return Err(match admin_token {
            None => anyhow!(
                "{url} requires CLUSTER_ADMIN_TOKEN (without it, a node only accepts admin calls from itself)"
            ),
            Some(_) => anyhow!("{url} rejected CLUSTER_ADMIN_TOKEN"),
        });
    }
    let body = resp.text().await.unwrap_or_default();
    Err(anyhow!("{url} returned {status}: {}", body.trim()))
}

fn require_db_url(url: Option<String>) -> anyhow::Result<String> {
    url.ok_or_else(|| anyhow!("DATABASE_URL (or --database-url) is required"))
}

async fn dispatch_db_command(
    cmd: Commands,
    store: &Store,
    admin_token: Option<&str>,
) -> anyhow::Result<()> {
    match cmd {
        Commands::Init => {
            store.migrate().await?;
            let rev = store.get_revision().await?;
            println!("Initialized cluster database (revision {rev}).");
            println!("\nJoin any server (works with 1, 2, or N nodes):");
            println!(
                "  DATABASE_URL=\"$DATABASE_URL\" cluster join --node-id ec2-1a --vpc-ip 10.0.1.10 --az us-east-1a"
            );
        }
        Commands::Status => {
            let snap = store.load_snapshot().await?;
            let leader = store.lease_holder("leader").await?;
            let ready_nodes = snap
                .nodes
                .iter()
                .filter(|n| n.status == NodeStatus::Ready)
                .count();
            println!(
                "Cluster revision: {} | Nodes: {}/{} ready | Leader: {}",
                snap.revision,
                ready_nodes,
                snap.nodes.len(),
                leader.as_deref().unwrap_or("(none)")
            );
            println!(
                "\n{:<22} {:<8} {:<10} {:<10} {:<14} IMAGE",
                "SERVICE", "READY", "SLOT", "STRATEGY", "SECRETS"
            );
            for svc in &snap.services {
                let healthy = snap
                    .instances
                    .iter()
                    .filter(|i| {
                        i.service_name == svc.name
                            && i.slot == svc.active_slot
                            && i.status == InstanceStatus::Healthy
                    })
                    .count();
                let sec = if svc.secrets_digest.is_empty() {
                    "-"
                } else {
                    &svc.secrets_digest[..svc.secrets_digest.len().min(10)]
                };
                println!(
                    "{:<22} {}/{:<6} {:<10} {:<10} {:<14} {}",
                    svc.name,
                    healthy,
                    svc.replicas,
                    svc.active_slot.as_str(),
                    svc.strategy.as_str(),
                    sec,
                    svc.image
                );
            }
        }
        Commands::Nodes => {
            let nodes = store.list_nodes().await?;
            let instances = store.list_instances(None, true).await?;
            let leader = store.lease_holder("leader").await?;
            println!(
                "{:<24} {:<10} {:<14} {:<15} {:<15} {:<9} HEARTBEAT",
                "NODE", "STATUS", "AZ", "VPC IP", "TAILSCALE", "INSTANCES"
            );
            for n in nodes {
                let count = instances.iter().filter(|i| i.node_id == n.id).count();
                let age = (Utc::now() - n.last_heartbeat_at).num_seconds();
                let label = if leader.as_deref() == Some(n.id.as_str()) {
                    format!("{} *", n.id)
                } else {
                    n.id.clone()
                };
                println!(
                    "{:<24} {:<10} {:<14} {:<15} {:<15} {:<9} {}s ago",
                    label,
                    n.status.as_str(),
                    n.az,
                    n.vpc_ip,
                    n.tailscale_ip.as_deref().unwrap_or("-"),
                    count,
                    age
                );
            }
        }
        Commands::Top { node } => {
            let nodes: Vec<_> = store
                .list_nodes()
                .await?
                .into_iter()
                .filter(|n| matches!(n.status, NodeStatus::Ready | NodeStatus::Draining))
                .filter(|n| node.as_deref().is_none_or(|id| n.id == id))
                .collect();
            if nodes.is_empty() {
                return Err(match node {
                    Some(id) => anyhow!("no ready or draining node '{id}'"),
                    None => anyhow!("no ready or draining nodes"),
                });
            }
            let client = reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(5))
                .build()?;
            let results = futures_util::future::join_all(nodes.iter().map(|n| {
                let mut req = client.get(format!("{}/v1/stats", admin_base_url(n)));
                if let Some(tok) = admin_token {
                    req = req.bearer_auth(tok);
                }
                async move {
                    let resp = admin_response(req.send().await?, admin_token).await?;
                    anyhow::Ok(resp.json::<serde_json::Value>().await?)
                }
            }))
            .await;

            let pct = |v: &serde_json::Value| {
                v.as_f64()
                    .map(|p| format!("{p:.1}%"))
                    .unwrap_or_else(|| "-".into())
            };
            let mem =
                |v: &serde_json::Value| v.as_u64().map(fmt_bytes).unwrap_or_else(|| "-".into());
            println!("{:<24} {:>7} {:>21} INSTANCES", "NODE", "CPU", "MEMORY");
            let mut rows = Vec::new();
            for (n, result) in nodes.iter().zip(results) {
                let stats = match result {
                    Ok(stats) => stats,
                    Err(err) => {
                        println!("{:<24} did not answer: {err:#}", n.id);
                        continue;
                    }
                };
                let instances = stats["instances"].as_array().cloned().unwrap_or_default();
                println!(
                    "{:<24} {:>7} {:>21} {}",
                    n.id,
                    pct(&stats["cpu_percent"]),
                    format!(
                        "{} / {}",
                        mem(&stats["memory_used_bytes"]),
                        mem(&stats["memory_total_bytes"])
                    ),
                    instances.len()
                );
                rows.extend(instances.into_iter().map(|i| (n.id.clone(), i)));
            }
            rows.sort_by(|(_, a), (_, b)| {
                let cpu = |i: &serde_json::Value| i["cpu_percent"].as_f64().unwrap_or(-1.0);
                cpu(b).total_cmp(&cpu(a))
            });
            if rows.is_empty() {
                return Ok(());
            }
            println!(
                "\n{:<24} {:<22} {:<9} {:>7} {:>10} {:>10}",
                "NODE", "SERVICE", "INSTANCE", "CPU%", "MEM", "LIMIT"
            );
            for (node_id, i) in rows {
                let id = i["instance_id"].as_str().unwrap_or("-");
                println!(
                    "{:<24} {:<22} {:<9} {:>7} {:>10} {:>10}",
                    node_id,
                    i["service"].as_str().unwrap_or("-"),
                    &id[..8.min(id.len())],
                    pct(&i["cpu_percent"]),
                    mem(&i["memory_bytes"]),
                    mem(&i["memory_limit_bytes"])
                );
            }
        }
        Commands::Apply { file, wait } => {
            let content = std::fs::read_to_string(&file)
                .with_context(|| format!("reading manifest {}", file.display()))?;
            let manifest = ClusterManifest::parse_toml(&content)?;
            let order = manifest.service_deploy_order()?;
            for name in &order {
                let spec = &manifest.services[name];
                let (svc, changed) = store.apply_service(name, spec).await?;
                println!(
                    "{:<22} gen={} {}",
                    svc.name,
                    svc.desired_generation,
                    if changed {
                        "updated (deploy queued)"
                    } else {
                        "unchanged"
                    }
                );
                if wait && changed {
                    wait_for_service_rollout(store, name).await?;
                }
            }
            for (name, job) in &manifest.cron {
                store.apply_cron_job(name, job).await?;
                println!(
                    "cron/{:<17} schedule=\"{}\" tz={}",
                    name, job.schedule, job.timezone
                );
            }
        }
        Commands::Deploy {
            service,
            image,
            strategy,
            wait,
        } => {
            let dep = store
                .deploy_service_image(&service, &image, strategy)
                .await?;
            store
                .record_event(
                    "deploy.started",
                    Some(&service),
                    None,
                    None,
                    &format!(
                        "Started {} deployment #{} to {}",
                        dep.strategy.as_str(),
                        dep.id,
                        dep.to_image
                    ),
                    json!({ "deployment_id": dep.id, "strategy": dep.strategy.as_str() }),
                )
                .await?;
            println!(
                "Started {} deployment #{} for '{}' -> {} (slot {})",
                dep.strategy.as_str(),
                dep.id,
                service,
                dep.to_image,
                dep.target_slot.as_str()
            );
            if wait {
                wait_for_service_rollout(store, &service).await?;
            }
        }
        Commands::Rollout {
            service,
            promote,
            weight_green,
        } => {
            if promote {
                let slot = store.promote_blue_green(&service).await?;
                store
                    .record_event(
                        "deploy.promoted",
                        Some(&service),
                        None,
                        None,
                        &format!("Promoted slot '{}' to 100% traffic", slot.as_str()),
                        json!({ "active_slot": slot.as_str() }),
                    )
                    .await?;
                println!(
                    "Promoted '{service}' -> active slot is now '{}'.",
                    slot.as_str()
                );
                return Ok(());
            }
            if let Some(green) = weight_green {
                if !(0..=100).contains(&green) {
                    return Err(anyhow!("weight_green must be between 0 and 100"));
                }
                let blue = 100 - green;
                store.set_route_weights(&service, blue, green).await?;
                println!("Updated '{service}' traffic split: blue={blue}%, green={green}%.");
                return Ok(());
            }
            let deps = store.list_deployments(&service, 5).await?;
            println!(
                "{:<6} {:<18} {:<11} {:<8} IMAGE",
                "ID", "STATUS", "STRATEGY", "SLOT"
            );
            for d in deps {
                println!(
                    "{:<6} {:<18} {:<11} {:<8} {}",
                    d.id,
                    d.status.as_str(),
                    d.strategy.as_str(),
                    d.target_slot.as_str(),
                    d.to_image
                );
                if let Some(reason) = d.failure_reason {
                    println!("       reason: {reason}");
                }
                if let Some(tail) = d.failure_log_tail {
                    println!("       logs:\n{}", indent(&tail, "         "));
                }
            }
        }
        Commands::Rollback { service, wait } => {
            let prev = store
                .rollback_service(&service, Some("manual_rollback"), None)
                .await?;
            store
                .record_event(
                    "deploy.rollback",
                    Some(&service),
                    None,
                    None,
                    &format!("Manual rollback to {prev}"),
                    json!({ "image": prev }),
                )
                .await?;
            println!("Rolled back '{service}' to {prev}.");
            if wait {
                let svc = store
                    .get_service(&service)
                    .await?
                    .ok_or_else(|| anyhow!("service '{service}' not found"))?;
                wait_for_service_generation(store, &service, svc.desired_generation, svc.replicas)
                    .await?;
            }
        }
        Commands::Restart { service, wait } => {
            let next_gen = store.restart_service(&service).await?;
            store
                .record_event(
                    "service.restarted",
                    Some(&service),
                    None,
                    None,
                    &format!("Triggered rolling restart (generation {next_gen})"),
                    json!({ "generation": next_gen }),
                )
                .await?;
            println!(
                "Triggered zero-downtime rolling restart for '{service}' (generation {next_gen})."
            );
            if wait {
                let svc = store
                    .get_service(&service)
                    .await?
                    .ok_or_else(|| anyhow!("service '{service}' not found"))?;
                wait_for_service_generation(store, &service, next_gen, svc.replicas).await?;
            }
        }
        Commands::Scale { service, replicas } => {
            store.scale_service(&service, replicas).await?;
            store
                .record_event(
                    "service.scaled",
                    Some(&service),
                    None,
                    None,
                    &format!("Scaled replicas to {replicas}"),
                    json!({ "replicas": replicas }),
                )
                .await?;
            println!("Scaled '{service}' to {replicas} replica(s).");
        }
        Commands::Logs {
            service,
            instance,
            follow,
            tail,
        } => {
            let (inst, node) =
                resolve_target_instance(store, &service, instance.as_deref(), false).await?;
            let url = format!(
                "{}/v1/instances/{}/logs?tail={}&follow={}",
                admin_base_url(&node),
                inst.id,
                tail,
                follow
            );
            let client = reqwest::Client::new();
            let mut req = client.get(&url);
            if let Some(tok) = admin_token {
                req = req.bearer_auth(tok);
            }
            let resp = match req.send().await {
                Ok(resp) => admin_response(resp, admin_token).await,
                Err(err) => Err(err.into()),
            };
            match resp {
                Ok(resp) => {
                    let mut stream = resp.bytes_stream();
                    let mut stdout = tokio::io::stdout();
                    while let Some(chunk) = stream.next().await {
                        let bytes = chunk?;
                        stdout.write_all(&bytes).await?;
                        stdout.flush().await?;
                    }
                }
                Err(err) => {
                    if let Some(saved) = inst.log_tail {
                        print!("{saved}");
                    } else {
                        return Err(
                            err.context("could not stream logs and no saved log_tail exists")
                        );
                    }
                }
            }
        }
        Commands::Exec {
            service,
            instance,
            cmd,
        } => {
            let (inst, node) =
                resolve_target_instance(store, &service, instance.as_deref(), true).await?;
            let host = admin_host(&node);
            let cmd_json = serde_json::to_string(&cmd)?;
            let encoded = urlencoding_minimal(&cmd_json);
            let ws_url = format!(
                "ws://{}:{}/v1/instances/{}/exec?cmd={}&tty=true",
                host, node.admin_port, inst.id, encoded
            );
            let mut req = ws_url.into_client_request()?;
            if let Some(tok) = admin_token {
                req.headers_mut()
                    .insert("Authorization", format!("Bearer {tok}").parse()?);
            }
            let (ws, _) = tokio_tungstenite::connect_async(req)
                .await
                .with_context(|| {
                    let hint = if admin_token.is_none() && host != "127.0.0.1" {
                        " (remote exec requires CLUSTER_ADMIN_TOKEN)"
                    } else {
                        ""
                    };
                    format!(
                        "connecting exec websocket to {host}:{}{hint}",
                        node.admin_port
                    )
                })?;
            let (mut ws_tx, mut ws_rx) = ws.split();

            let mut read_task = tokio::spawn(async move {
                let mut stdout = tokio::io::stdout();
                while let Some(Ok(msg)) = ws_rx.next().await {
                    match msg {
                        Message::Binary(b) => {
                            let _ = stdout.write_all(&b).await;
                            let _ = stdout.flush().await;
                        }
                        Message::Text(t) => {
                            let _ = stdout.write_all(t.as_bytes()).await;
                            let _ = stdout.flush().await;
                        }
                        Message::Close(_) => break,
                        _ => {}
                    }
                }
            });

            let mut write_task = tokio::spawn(async move {
                let mut stdin = tokio::io::stdin();
                let mut buf = [0u8; 1024];
                loop {
                    match stdin.read(&mut buf).await {
                        Ok(0) | Err(_) => {
                            // Tell the node stdin ended (an empty message), so a command fed
                            // from a pipe sees EOF and its remaining output still arrives.
                            let _ = ws_tx.send(Message::Binary(Vec::new().into())).await;
                            break;
                        }
                        Ok(n) => {
                            if ws_tx
                                .send(Message::Binary(buf[..n].to_vec().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    }
                }
            });

            tokio::select! {
                _ = &mut read_task => write_task.abort(),
                _ = &mut write_task => {
                    let _ = read_task.await;
                }
            }
        }
        Commands::Inspect { service } => {
            let svc = store
                .get_service(&service)
                .await?
                .ok_or_else(|| anyhow!("service '{service}' not found"))?;
            let instances = store.list_instances(Some(&service), false).await?;
            let routes: Vec<_> = store
                .list_routes()
                .await?
                .into_iter()
                .filter(|r| r.service_name == service)
                .collect();
            let deps = store.list_deployments(&service, 5).await?;

            println!("Service:       {}", svc.name);
            println!("Image:         {}", svc.image);
            println!(
                "Previous:      {}",
                svc.previous_image.as_deref().unwrap_or("-")
            );
            println!(
                "Replicas:      {} (spread={})",
                svc.replicas, svc.spread_across_nodes
            );
            println!(
                "Strategy:      {} (active slot: {})",
                svc.strategy.as_str(),
                svc.active_slot.as_str()
            );
            println!("Generation:    {}", svc.desired_generation);
            println!("Config hash:   {}", svc.config_hash);
            println!(
                "Secrets hash:  {}",
                if svc.secrets_digest.is_empty() {
                    "-"
                } else {
                    &svc.secrets_digest
                }
            );
            println!(
                "Resources:     {} MiB RAM, cpu_weight={}, scratch={:?} MiB",
                svc.memory_mb, svc.cpu_weight, svc.scratch_mb
            );
            println!(
                "IAM role:      {}",
                svc.iam_role_arn.as_deref().unwrap_or("-")
            );
            println!("Depends on:    {:?}", svc.depends_on);

            if !routes.is_empty() {
                println!("\nRoutes:");
                for r in routes {
                    println!(
                        "  {} {} ({}) -> blue:{}% green:{}%",
                        r.host,
                        r.path,
                        r.match_type.as_str(),
                        r.blue_weight,
                        r.green_weight
                    );
                }
            }

            println!("\nInstances (live + recent):");
            for i in instances.into_iter().take(12) {
                println!(
                    "  {}  node={:<16} slot={:<5} gen={:<3} status={:<9} port={:<6} reason={}",
                    &i.id[..8.min(i.id.len())],
                    i.node_id,
                    i.slot.as_str(),
                    i.generation,
                    i.status.as_str(),
                    i.host_port
                        .map(|p| p.to_string())
                        .unwrap_or_else(|| "-".into()),
                    i.exit_reason.as_deref().unwrap_or("-")
                );
                if let Some(tail) = i.log_tail
                    && !tail.trim().is_empty()
                {
                    println!("{}", indent(&tail, "    | "));
                }
            }

            if !deps.is_empty() {
                println!("\nRecent deployments:");
                for d in deps {
                    println!(
                        "  #{} {} {} -> {} (slot {})",
                        d.id,
                        d.status.as_str(),
                        d.strategy.as_str(),
                        d.to_image,
                        d.target_slot.as_str()
                    );
                }
            }
        }
        Commands::Events { service, limit } => {
            let events = store.list_events(service.as_deref(), limit).await?;
            for e in events {
                println!(
                    "{}  {:<22} {:<16} {}",
                    e.created_at.format("%Y-%m-%d %H:%M:%S"),
                    e.kind,
                    e.service_name.as_deref().unwrap_or("-"),
                    e.message
                );
            }
        }
        Commands::Secrets { action } => match action {
            SecretsAction::Status => {
                for svc in store.list_services().await? {
                    println!(
                        "{:<22} refs={:<3} digest={}",
                        svc.name,
                        svc.secret_refs.len(),
                        if svc.secrets_digest.is_empty() {
                            "-"
                        } else {
                            &svc.secrets_digest
                        }
                    );
                }
            }
            SecretsAction::Sync { service } => {
                let nodes = store.list_nodes().await?;
                let leader_id = store.lease_holder("leader").await?;
                let target = pick_action_node(&nodes, leader_id.as_deref())
                    .ok_or_else(|| anyhow!("no ready node available to sync secrets"))?;
                let mut url = format!("{}/v1/secrets/sync", admin_base_url(target));
                if let Some(s) = &service {
                    url.push_str(&format!("?service={s}"));
                }
                let client = reqwest::Client::new();
                let mut req = client.post(&url);
                if let Some(tok) = admin_token {
                    req = req.bearer_auth(tok);
                }
                let resp = admin_response(req.send().await?, admin_token).await?;
                let body: serde_json::Value = resp.json().await?;
                println!("Secrets sync result: {body}");
            }
        },
        Commands::Cron { action } => match action {
            CronAction::List => {
                let jobs = store.list_cron_jobs().await?;
                println!(
                    "{:<22} {:<16} {:<18} {:<10} {:<10} LAST SCHEDULED",
                    "JOB", "SCHEDULE", "TIMEZONE", "POLICY", "SUSPENDED"
                );
                for j in jobs {
                    println!(
                        "{:<22} {:<16} {:<18} {:<10} {:<10} {}",
                        j.name,
                        j.schedule,
                        j.timezone,
                        j.concurrency_policy.as_str(),
                        j.suspended,
                        j.last_scheduled_at
                            .map(|t| t.format("%Y-%m-%d %H:%M UTC").to_string())
                            .unwrap_or_else(|| "-".into())
                    );
                }
            }
            CronAction::Run { name } => {
                let nodes = store.list_nodes().await?;
                let target = pick_action_node(&nodes, None)
                    .ok_or_else(|| anyhow!("no ready node available"))?;
                let url = format!("{}/v1/cron/{name}/run", admin_base_url(target));
                let client = reqwest::Client::new();
                let mut req = client.post(&url);
                if let Some(tok) = admin_token {
                    req = req.bearer_auth(tok);
                }
                let resp = req.send().await?;
                if resp.status() == reqwest::StatusCode::NOT_FOUND {
                    return Err(anyhow!("cron job '{name}' not found"));
                }
                let body: serde_json::Value =
                    admin_response(resp, admin_token).await?.json().await?;
                if body["started"].as_bool() != Some(true) {
                    return Err(anyhow!(
                        "cron job '{name}' did not start: a previous run is still active and its concurrency policy forbids overlap"
                    ));
                }
                println!("Started cron job '{name}' on {}.", target.id);
            }
            CronAction::Suspend { name } => {
                if !store.set_cron_suspended(&name, true).await? {
                    return Err(anyhow!("cron job '{name}' not found"));
                }
                println!("Suspended cron job '{name}'.");
            }
            CronAction::Resume { name } => {
                if !store.set_cron_suspended(&name, false).await? {
                    return Err(anyhow!("cron job '{name}' not found"));
                }
                println!("Resumed cron job '{name}'.");
            }
            CronAction::History { name, limit } => {
                let runs = store.list_cron_runs(name.as_deref(), limit).await?;
                println!(
                    "{:<6} {:<20} {:<12} {:<14} {:<6} SCHEDULED",
                    "RUN", "JOB", "STATUS", "NODE", "EXIT"
                );
                for r in runs {
                    println!(
                        "{:<6} {:<20} {:<12} {:<14} {:<6} {}",
                        r.id,
                        r.cron_job_name,
                        r.status.as_str(),
                        r.node_id,
                        r.exit_code
                            .map(|c| c.to_string())
                            .unwrap_or_else(|| "-".into()),
                        r.scheduled_at.format("%Y-%m-%d %H:%M UTC")
                    );
                }
            }
        },
        Commands::Drain {
            node,
            wait,
            timeout,
        } => {
            if !store.set_node_status(&node, NodeStatus::Draining).await? {
                return Err(anyhow!("node '{node}' not found"));
            }
            store
                .record_event(
                    "node.draining",
                    None,
                    Some(&node),
                    None,
                    "Node marked draining; leader will shift replicas to healthy peers before SIGTERM",
                    json!({}),
                )
                .await?;
            println!(
                "Marked '{node}' as draining. Workloads will shift to ready peers before stopping."
            );
            if wait {
                wait_for_node_drain(store, &node, timeout).await?;
            }
        }
        Commands::Undrain { node } => {
            let status = store
                .list_nodes()
                .await?
                .into_iter()
                .find(|n| n.id == node)
                .ok_or_else(|| anyhow!("node '{node}' not found"))?
                .status;
            if status != NodeStatus::Draining {
                return Err(anyhow!(
                    "node '{node}' is {}, not draining",
                    status.as_str()
                ));
            }
            store.set_node_status(&node, NodeStatus::Ready).await?;
            store
                .record_event(
                    "node.ready",
                    None,
                    Some(&node),
                    None,
                    "Node returned to service; leader may schedule and rebalance replicas onto it",
                    json!({}),
                )
                .await?;
            println!("Marked '{node}' as ready. The leader can schedule workloads on it again.");
        }
        Commands::Remove { node } => {
            store.remove_node(&node).await?;
            store
                .record_event(
                    "node.removed",
                    None,
                    Some(&node),
                    None,
                    "Node removed",
                    json!({}),
                )
                .await?;
            println!("Removed node '{node}'.");
        }
        Commands::Join(_) | Commands::Upgrade { .. } => unreachable!(),
    }
    Ok(())
}

async fn resolve_target_instance(
    store: &Store,
    service: &str,
    instance_prefix: Option<&str>,
    live_only: bool,
) -> anyhow::Result<(cluster_core::Instance, cluster_core::Node)> {
    let instances = store.list_instances(Some(service), live_only).await?;
    let inst = match instance_prefix {
        Some(prefix) => instances
            .into_iter()
            .find(|i| i.id.starts_with(prefix))
            .ok_or_else(|| anyhow!("no instance matching '{prefix}' for service '{service}'"))?,
        None => instances
            .into_iter()
            .find(|i| i.status == InstanceStatus::Healthy)
            .ok_or_else(|| anyhow!("no healthy instance found for service '{service}'"))?,
    };
    let nodes = store.list_nodes().await?;
    let node = nodes
        .into_iter()
        .find(|n| n.id == inst.node_id)
        .ok_or_else(|| {
            anyhow!(
                "node '{}' for instance '{}' not found",
                inst.node_id,
                inst.id
            )
        })?;
    Ok((inst, node))
}

/// How long `--wait` waits for a rollout: the service's deploy timeout (after which the
/// leader rolls back or fails it) plus a drain per replica and some slack.
async fn rollout_wait_budget(store: &Store, service: &str) -> anyhow::Result<std::time::Duration> {
    let svc = store
        .get_service(service)
        .await?
        .ok_or_else(|| anyhow!("service '{service}' not found"))?;
    let secs = i64::from(svc.deploy_timeout_seconds)
        + i64::from(svc.drain_seconds) * i64::from(svc.replicas.max(1))
        + 60;
    Ok(std::time::Duration::from_secs(secs.max(60) as u64))
}

async fn wait_for_service_rollout(store: &Store, service: &str) -> anyhow::Result<()> {
    let deadline = std::time::Instant::now() + rollout_wait_budget(store, service).await?;
    loop {
        if let Some(dep) = store.list_deployments(service, 1).await?.into_iter().next() {
            match dep.status {
                DeploymentStatus::Succeeded => {
                    println!("  {service}: deployment #{} succeeded", dep.id);
                    return Ok(());
                }
                DeploymentStatus::AwaitingCutover => {
                    println!(
                        "  {service}: slot '{}' healthy and awaiting cutover (`cluster rollout {service} --promote`)",
                        dep.target_slot.as_str()
                    );
                    return Ok(());
                }
                DeploymentStatus::RolledBack | DeploymentStatus::Failed => {
                    let reason = dep.failure_reason.unwrap_or_else(|| "unknown".into());
                    let logs = dep.failure_log_tail.unwrap_or_default();
                    return Err(anyhow!(
                        "{service}: deployment #{} {} ({reason})\n{logs}",
                        dep.id,
                        dep.status.as_str()
                    ));
                }
                DeploymentStatus::InProgress => {}
            }
        }
        if std::time::Instant::now() > deadline {
            return Err(anyhow!("timed out waiting for '{service}' rollout"));
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

async fn wait_for_service_generation(
    store: &Store,
    service: &str,
    target_generation: i64,
    desired_replicas: i32,
) -> anyhow::Result<()> {
    let deadline = std::time::Instant::now() + rollout_wait_budget(store, service).await?;
    loop {
        let live = store.list_instances(Some(service), true).await?;
        let target_healthy = live
            .iter()
            .filter(|i| i.generation == target_generation && i.status == InstanceStatus::Healthy)
            .count() as i32;
        let older_live = live
            .iter()
            .filter(|i| i.generation < target_generation)
            .count();
        if target_healthy >= desired_replicas && older_live == 0 {
            println!(
                "  {service}: generation {target_generation} healthy ({target_healthy}/{desired_replicas})"
            );
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            return Err(anyhow!(
                "timed out waiting for '{service}' generation {target_generation} ({target_healthy}/{desired_replicas} healthy, {older_live} older still draining)"
            ));
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

/// Polls every 2s until `node` runs no live instances and no cron runs, printing progress
/// whenever the counts change.
async fn wait_for_node_drain(store: &Store, node: &str, timeout_secs: u64) -> anyhow::Result<()> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
    let mut last = None;
    loop {
        let status = store
            .list_nodes()
            .await?
            .into_iter()
            .find(|n| n.id == node)
            .map(|n| n.status);
        if status == Some(NodeStatus::Ready) {
            return Err(anyhow!("'{node}' was returned to service while draining"));
        }
        let instances = store
            .list_instances(None, true)
            .await?
            .into_iter()
            .filter(|i| i.node_id == node)
            .count();
        let cron_runs = store
            .list_all_active_cron_runs()
            .await?
            .into_iter()
            .filter(|r| r.node_id == node)
            .count();
        let left = if cron_runs == 0 {
            format!("{instances} live instances left")
        } else {
            format!("{instances} live instances and {cron_runs} cron runs left")
        };
        if instances == 0 && cron_runs == 0 {
            println!("  {node}: drained");
            return Ok(());
        }
        if last != Some((instances, cron_runs)) {
            println!("  {node}: {left}");
            last = Some((instances, cron_runs));
        }
        if std::time::Instant::now() > deadline {
            return Err(anyhow!(
                "timed out after {timeout_secs}s waiting for '{node}' to drain ({left}); replicas only move once another ready node can take them"
            ));
        }
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    }
}

fn cmd_upgrade(
    binary: Option<PathBuf>,
    target: Option<PathBuf>,
    restart_service: bool,
) -> anyhow::Result<()> {
    let Some(src) = binary else {
        println!(
            "Current cluster CLI/agent version: {}",
            env!("CARGO_PKG_VERSION")
        );
        println!("To upgrade this node atomically:");
        println!("  cluster upgrade --binary /tmp/cluster-linux-arm64 --restart-service");
        return Ok(());
    };
    let dest = match target {
        Some(t) => t,
        None => std::env::current_exe().context("locating current binary")?,
    };
    let tmp = dest.with_extension("upgrade.tmp");
    std::fs::copy(&src, &tmp)
        .with_context(|| format!("copying {} to {}", src.display(), tmp.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o755))?;
    }
    std::fs::rename(&tmp, &dest)
        .with_context(|| format!("atomically replacing {}", dest.display()))?;
    println!("Replaced {} with {}.", dest.display(), src.display());
    if restart_service {
        let status = std::process::Command::new("systemctl")
            .args(["restart", "cluster-agent.service"])
            .status()
            .context("restarting cluster-agent.service")?;
        if !status.success() {
            return Err(anyhow!("systemctl restart cluster-agent.service failed"));
        }
        println!("Restarted cluster-agent.service.");
    }
    Ok(())
}

fn print_systemd_unit(
    node_id: &str,
    vpc_ip: &str,
    tailscale_ip: Option<&str>,
    az: &str,
    proxy_binds: &[String],
    admin_bind: &str,
    iam_broker_port: i32,
) {
    // The socket unit owns every listening socket, so connections wait in the kernel instead
    // of being refused while the agent restarts. `10.88.0.1:8080` is the internal proxy on
    // the container bridge, which doesn't exist yet at boot (hence `FreeBind`).
    let wildcard = proxy_binds
        .iter()
        .any(|b| b == "0.0.0.0:8080" || b == "[::]:8080");
    let internal = (!wildcard).then_some("10.88.0.1:8080");
    let listens: String = proxy_binds
        .iter()
        .map(String::as_str)
        .chain(internal)
        .chain([admin_bind])
        .map(|b| format!("ListenStream={b}\n"))
        .collect();
    println!(
        r#"# /etc/systemd/system/cluster-agent.socket
[Unit]
Description=cluster agent listening sockets (kept open across agent restarts)

[Socket]
{listens}ListenStream=0.0.0.0:{iam_broker_port}
FreeBind=yes
Backlog=4096
Service=cluster-agent.service

[Install]
WantedBy=sockets.target

# /etc/systemd/system/cluster-agent.service"#
    );
    let binds: String = proxy_binds
        .iter()
        .map(|b| format!("--proxy-bind {b}"))
        .collect::<Vec<_>>()
        .join(" ");
    let ts_flag = tailscale_ip
        .map(|ip| format!(" --tailscale-ip {ip}"))
        .unwrap_or_default();
    println!(
        r#"[Unit]
Description=cluster node agent and Pingora edge proxy
After=network-online.target podman.socket cluster-agent.socket
Wants=network-online.target podman.socket
Requires=cluster-agent.socket

[Service]
Type=simple
EnvironmentFile=/etc/cluster/agent.env
ExecStart=/usr/local/bin/cluster join --node-id {node_id} --vpc-ip {vpc_ip}{ts_flag} --az {az} {binds} --admin-bind {admin_bind}
Restart=always
RestartSec=2
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target"#
    );
}

/// Bytes as MiB below 1 GiB, GiB above.
fn fmt_bytes(bytes: u64) -> String {
    const MIB: f64 = 1024.0 * 1024.0;
    let b = bytes as f64;
    if b >= 1024.0 * MIB {
        format!("{:.1} GiB", b / (1024.0 * MIB))
    } else {
        format!("{:.0} MiB", b / MIB)
    }
}

fn indent(s: &str, prefix: &str) -> String {
    s.lines()
        .map(|l| format!("{prefix}{l}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn urlencoding_minimal(input: &str) -> String {
    let mut out = String::with_capacity(input.len() * 2);
    for b in input.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[allow(dead_code)]
fn _slot_used(_: Slot) {}
