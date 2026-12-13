pub mod admin;
pub mod cron_runner;
pub mod iam;
pub mod reconciler;
pub mod secrets;
pub mod ui;

use crate::admin::{AdminState, CfAccessConfig, build_admin_router};
use crate::cron_runner::CronRunner;
use crate::iam::LocalIamBroker;
use crate::reconciler::{Agent, AgentConfig};
use crate::secrets::SecretProvider;
use arc_swap::ArcSwap;
use chrono::Utc;
use cluster_core::Store;
use cluster_proxy::{ClusterProxy, InFlight, ProxyServer, RouteMetrics, RoutingTable};
use cluster_runtime::ContainerRuntime;
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{BorrowedFd, FromRawFd, OwnedFd};
use std::sync::Arc;
use tracing::{error, info, warn};

pub struct DaemonOptions {
    pub agent_config: AgentConfig,
    pub proxy_binds: Vec<String>,
    pub admin_bind: String,
    pub admin_token: Option<String>,
    pub ui_cf_access: Option<CfAccessConfig>,
    /// Enables `X-Cluster-Slot` previews for requests carrying this `X-Cluster-Preview-Token`.
    pub preview_token: Option<String>,
    pub axiom_token: Option<String>,
    pub axiom_dataset: Option<String>,
    /// Listening sockets from systemd socket activation (`take_systemd_listeners`). The
    /// proxy, admin API and IAM broker serve on the ones matching their bind addresses, so
    /// those sockets stay open, and queue new connections, while the agent restarts.
    pub inherited_listeners: Vec<TcpListener>,
}

/// Longest a stopping agent waits for in-flight proxied requests to finish.
const PROXY_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// Takes the listening sockets systemd passed this process (`LISTEN_PID`/`LISTEN_FDS`) and
/// makes them close-on-exec, so containers and helper processes never inherit them.
/// Call at startup before spawning threads: it removes `LISTEN_*` from the environment.
pub fn take_systemd_listeners() -> Vec<TcpListener> {
    let for_us = std::env::var("LISTEN_PID")
        .ok()
        .and_then(|pid| pid.parse::<u32>().ok())
        == Some(std::process::id());
    let count = std::env::var("LISTEN_FDS")
        .ok()
        .and_then(|n| n.parse::<i32>().ok())
        .unwrap_or(0);
    // SAFETY: called at process startup before any other thread exists.
    unsafe {
        for var in ["LISTEN_PID", "LISTEN_FDS", "LISTEN_FDNAMES"] {
            std::env::remove_var(var);
        }
    }
    if !for_us {
        return Vec::new();
    }
    (3..3 + count)
        .filter_map(|fd| {
            // SAFETY: systemd passes this process descriptors 3..3+LISTEN_FDS; this only
            // borrows one long enough to duplicate it, and fails cleanly if it was closed.
            let dup = unsafe { BorrowedFd::borrow_raw(fd) }
                .try_clone_to_owned()
                .ok()?;
            // The duplicate is close-on-exec; close the inheritable original.
            // SAFETY: `fd` is open (it was just duplicated) and nothing else owns it.
            drop(unsafe { OwnedFd::from_raw_fd(fd) });
            let listener = TcpListener::from(dup);
            listener.local_addr().ok()?;
            Some(listener)
        })
        .collect()
}

/// Removes and returns the inherited listener bound to `bind`, if there is one.
fn take_inherited(inherited: &mut Vec<TcpListener>, bind: &str) -> Option<TcpListener> {
    let want: SocketAddr = bind.parse().ok()?;
    let index = inherited
        .iter()
        .position(|l| l.local_addr().is_ok_and(|addr| addr == want))?;
    Some(inherited.swap_remove(index))
}

/// Serves on the inherited socket for `bind` when systemd passed one, else binds it.
async fn listen(
    inherited: &mut Vec<TcpListener>,
    bind: &str,
) -> anyhow::Result<tokio::net::TcpListener> {
    match take_inherited(inherited, bind) {
        Some(listener) => {
            listener.set_nonblocking(true)?;
            info!(bind, "using listening socket from systemd");
            Ok(tokio::net::TcpListener::from_std(listener)?)
        }
        None => Ok(tokio::net::TcpListener::bind(bind).await?),
    }
}

/// Waits for in-flight proxied requests to finish before the process exits. Pingora has
/// already stopped accepting; with socket activation, new connections wait in the
/// systemd-held socket for the next agent instead of being refused.
async fn drain_proxy(in_flight: &InFlight) {
    // A connection Pingora accepted just before the signal isn't counted until its request
    // headers arrive, which takes milliseconds; give those a moment to register.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let deadline = tokio::time::Instant::now() + PROXY_DRAIN_TIMEOUT;
    while in_flight.count() > 0 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    match in_flight.count() {
        0 => info!("proxy drained"),
        left => warn!(left, "stopping with proxied requests still in flight"),
    }
}

/// A ticker that waits a full period after a slow tick instead of firing the missed
/// ticks back to back (tokio's default), so a long image pull or Postgres stall never
/// turns into a burst of reconcile passes or queries.
fn every(period: std::time::Duration) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

/// Starts the full single-binary node daemon:
/// - Pingora 0.9.0 L7 edge & internal proxy on its dedicated thread
/// - Per-container AWS ECS-style IAM credential broker
/// - Tailscale/VPC admin HTTP+WebSocket API (`logs`, `exec`, `secrets sync`, `cron run`) and read-only admin UI at `/ui`
/// - Level-triggered reconciler, heartbeat, secrets sync, image GC, and CronJob loops
pub async fn run_daemon(
    opts: DaemonOptions,
    store: Store,
    runtime: Arc<dyn ContainerRuntime>,
    secrets: Arc<dyn SecretProvider>,
    iam: LocalIamBroker,
) -> anyhow::Result<()> {
    let mut inherited = opts.inherited_listeners;
    // `Agent::new` fills this from the local snapshot cache, so the proxy routes to the
    // containers that kept running across a restart before Postgres answers.
    let routing_table = Arc::new(ArcSwap::from_pointee(RoutingTable::empty(
        &opts.agent_config.node_id,
    )));
    let metrics = RouteMetrics::new();
    let in_flight = InFlight::default();

    if let (Some(token), Some(dataset)) = (opts.axiom_token, opts.axiom_dataset) {
        metrics.clone().spawn_axiom_flusher(token, dataset);
    }

    let agent = Arc::new(Agent::new(
        opts.agent_config.clone(),
        store.clone(),
        runtime.clone(),
        secrets.clone(),
        iam.clone(),
        routing_table.clone(),
    ));
    // The proxy and IAM broker start before anything touches Postgres, so a restarting
    // agent serves traffic and credentials again as soon as the process is up.
    // 0. Ensure host container networking (e.g. `cluster0` bridge with `10.88.0.1`) exists
    //    before Pingora binds the internal service-discovery listener.
    if let Err(err) = agent.runtime.ensure_network_ready().await {
        warn!(error = %err, "failed to prepare container network before proxy startup");
    }

    // 1. Spawn Pingora proxy on its own OS thread (Pingora manages its own runtime).
    if !opts.proxy_binds.is_empty() {
        let mut binds = opts.proxy_binds.clone();
        if let Some(gw) = agent.runtime.internal_proxy_ip() {
            let internal_bind = format!("{gw}:8080");
            let has_wildcard = binds
                .iter()
                .any(|b| b == "0.0.0.0:8080" || b == "[::]:8080");
            if !has_wildcard && !binds.iter().any(|b| b == &internal_bind) {
                binds.push(internal_bind);
            }
        }
        let inherited_binds: Vec<(String, TcpListener)> = binds
            .iter()
            .filter_map(|bind| Some((bind.clone(), take_inherited(&mut inherited, bind)?)))
            .collect();
        if !inherited_binds.is_empty() {
            info!(
                binds = ?inherited_binds.iter().map(|(b, _)| b).collect::<Vec<_>>(),
                "proxy using listening sockets from systemd"
            );
        }
        let mut proxy = ClusterProxy::new(
            opts.agent_config.node_id.clone(),
            routing_table.clone(),
            metrics.clone(),
            opts.preview_token.clone(),
        );
        proxy.in_flight = in_flight.clone();
        let server = ProxyServer {
            bind_addrs: binds,
            inherited: inherited_binds,
            proxy,
        };
        std::thread::Builder::new()
            .name("pingora-proxy".into())
            .spawn(move || {
                if let Err(err) = server.run_forever() {
                    error!(error = %err, "Pingora proxy exited with error");
                }
            })?;
    }

    // 2. Spawn local ECS-style IAM credential broker on all local interfaces (port 9444
    //    is not exposed in EC2 security groups) so containers reach it via the AWS-SDK-allowlisted
    //    link-local IP `169.254.170.2:9444` attached to `cluster0`.
    let iam_bind = format!("0.0.0.0:{}", opts.agent_config.iam_broker_port);
    let iam_listener = listen(&mut inherited, &iam_bind).await?;
    let iam_router = iam.clone().router();
    info!(bind = %iam_bind, "ECS-style IAM credential broker listening");
    tokio::spawn(async move {
        if let Err(err) = axum::serve(iam_listener, iam_router).await {
            error!(error = %err, "IAM broker exited");
        }
    });

    agent.register_node().await?;

    let cron = Arc::new(CronRunner::new(
        opts.agent_config.node_id.clone(),
        opts.agent_config.vpc_ip.clone(),
        opts.agent_config.iam_broker_port,
        store.clone(),
        runtime,
        secrets,
        iam.clone(),
    ));
    if let Err(err) = cron.recover_after_restart().await {
        warn!(error = %err, "failed to recover cron runs interrupted by a restart");
    }

    // 3. Spawn VPC/loopback admin HTTP+WS server.
    // Cloudflare Access headers are enforced per-connection to loopback peers only
    // (`peer.ip().is_loopback()` in `check_ui_auth`), so binding `0.0.0.0:9443` safely
    // supports peer-to-peer bearer-authenticated metrics/logs inside the VPC security group
    // while keeping Cloudflare Access strictly local to host `cloudflared`.
    let cf_access = opts.ui_cf_access.inspect(|cfg| {
        info!(
            email = %cfg.allowed_email,
            "enabled Cloudflare Access auth for Admin UI (loopback peers only)"
        );
    });
    if opts.admin_token.as_deref().is_none_or(str::is_empty) {
        warn!(
            "CLUSTER_ADMIN_TOKEN is not set: exec, raw logs and metrics answer loopback callers only, so the admin UI and CLI can't reach other nodes' logs, metrics or exec"
        );
    }
    let admin_router = build_admin_router(AdminState {
        agent: agent.clone(),
        cron: cron.clone(),
        metrics,
        auth_token: opts.admin_token,
        cf_access,
        ui: Default::default(),
    });
    let admin_listener = listen(&mut inherited, &opts.admin_bind).await?;
    for unused in inherited.drain(..) {
        warn!(addr = ?unused.local_addr().ok(), "ignoring a systemd socket that matches no bind address");
    }
    info!(bind = %opts.admin_bind, "node admin API listening");
    tokio::spawn(async move {
        if let Err(err) = axum::serve(
            admin_listener,
            admin_router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .await
        {
            error!(error = %err, "admin API exited");
        }
    });

    // 4. Spawn heartbeat loop (every 5s).
    {
        let store = store.clone();
        let node_id = opts.agent_config.node_id.clone();
        tokio::spawn(async move {
            let mut interval = every(std::time::Duration::from_secs(5));
            loop {
                interval.tick().await;
                if let Err(err) = store.heartbeat_node(&node_id).await {
                    warn!(error = %err, "heartbeat failed (data plane continues via local cache)");
                }
            }
        });
    }

    // 5. Spawn AWS Secrets Manager VersionId watcher (every 60s on leader).
    {
        let agent = agent.clone();
        tokio::spawn(async move {
            let mut interval = every(std::time::Duration::from_secs(60));
            loop {
                interval.tick().await;
                if let Ok(Some(holder)) = agent.store.lease_holder("leader").await
                    && holder == agent.config.node_id
                    && let Err(err) = agent.sync_secrets_once(None).await
                {
                    warn!(error = %err, "periodic secrets sync failed");
                }
            }
        });
    }

    // 6. Spawn CronJob ticker (every 10s; Postgres UNIQUE enforces at-most-once across nodes).
    {
        let cron = cron.clone();
        tokio::spawn(async move {
            let mut interval = every(std::time::Duration::from_secs(10));
            loop {
                interval.tick().await;
                if let Err(err) = cron.tick_at(Utc::now()).await {
                    warn!(error = %err, "cron tick failed");
                }
            }
        });
    }

    // 7. Spawn image garbage collector every 6h (keeps active, live, cron and last 2 rollback
    //    images). The first run waits 10 minutes so agent restarts and upgrades don't prune
    //    while containers that survived the restart are being reconciled.
    {
        let agent = agent.clone();
        tokio::spawn(async move {
            let mut interval = every(std::time::Duration::from_secs(6 * 3600));
            interval.reset_after(std::time::Duration::from_secs(600));
            loop {
                interval.tick().await;
                match agent.prune_images_once().await {
                    Ok(n) if n > 0 => info!(removed = n, "pruned unused container images"),
                    Ok(_) => {}
                    Err(err) => warn!(error = %err, "image GC failed"),
                }
            }
        });
    }

    // 8. Spawn hourly history retention on the leader (ended instances, cron runs, events
    //    and old deployments), so these tables don't grow for as long as the cluster lives.
    {
        let agent = agent.clone();
        tokio::spawn(async move {
            let mut interval = every(std::time::Duration::from_secs(3600));
            loop {
                interval.tick().await;
                if !matches!(agent.store.lease_holder("leader").await, Ok(Some(holder)) if holder == agent.config.node_id)
                {
                    continue;
                }
                match agent.store.prune_history().await {
                    Ok(n) if n > 0 => info!(removed = n, "pruned old cluster history"),
                    Ok(_) => {}
                    Err(err) => warn!(error = %err, "history pruning failed"),
                }
            }
        });
    }

    // 9. Main reconciliation loop (1s cadence, resilient to transient Postgres outages),
    // with clean SIGINT/SIGTERM handling so `systemctl stop` releases Postgres connections and exits 0.
    let mut interval = every(std::time::Duration::from_secs(1));
    #[cfg(unix)]
    let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;

    loop {
        #[cfg(unix)]
        tokio::select! {
            _ = interval.tick() => {}
            _ = tokio::signal::ctrl_c() => {
                info!("received SIGINT, releasing leader lease and closing Postgres pool");
                let _ = store.release_lease("leader", &opts.agent_config.node_id).await;
                store.pool().close().await;
                return Ok(());
            }
            _ = sigterm.recv() => {
                info!("received SIGTERM, draining proxy, releasing leader lease and closing Postgres pool");
                drain_proxy(&in_flight).await;
                let _ = store.release_lease("leader", &opts.agent_config.node_id).await;
                store.pool().close().await;
                return Ok(());
            }
        }
        #[cfg(not(unix))]
        tokio::select! {
            _ = interval.tick() => {}
            _ = tokio::signal::ctrl_c() => {
                info!("received SIGINT, releasing leader lease and closing Postgres pool");
                let _ = store.release_lease("leader", &opts.agent_config.node_id).await;
                store.pool().close().await;
                return Ok(());
            }
        }
        if let Err(err) = agent.reconcile_once().await {
            warn!(error = %err, "reconcile tick failed; Pingora continues serving from cached snapshot");
        }
    }
}
