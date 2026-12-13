//! Read-only admin UI served by every node's admin API.
//!
//! The page is a dependency-free static SPA compiled into the binary. Its JSON API
//! reads the agent's local snapshot (refreshed every reconcile tick, so it costs no
//! extra Postgres queries) plus one small aggregate query, cached for a few seconds so
//! any number of open tabs share it. Logs and route metrics live on each node, so this
//! node proxies them from the node that owns them, using the shared admin token.
//!
//! Every data endpoint requires `CLUSTER_ADMIN_TOKEN`; without one the UI stays off.
//! Responses never contain secret values or env values: services and cron jobs expose
//! env keys, secret refs, and version digests only.

use crate::admin::{AdminState, LogsQuery, check_ui_auth, local_logs};
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use chrono::Utc;
use cluster_core::{ClusterSnapshot, NodeStatus};
use serde_json::{Value, json};
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

const OVERVIEW_TTL: Duration = Duration::from_secs(3);
const MAX_LOG_TAIL: usize = 5000;

const INDEX_HTML: &str = include_str!("../ui/index.html");
const APP_JS: &str = include_str!("../ui/app.js");
const APP_CSS: &str = include_str!("../ui/app.css");

pub struct UiState {
    http: reqwest::Client,
    overview: Mutex<Option<(Instant, Bytes)>>,
}

impl Default for UiState {
    fn default() -> Self {
        Self {
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(2))
                .build()
                .expect("valid reqwest client"),
            overview: Mutex::new(None),
        }
    }
}

pub fn router() -> Router<AdminState> {
    Router::new()
        .route(
            "/",
            get(|| async { asset(INDEX_HTML, "text/html; charset=utf-8") }),
        )
        .route(
            "/ui",
            get(|| async { asset(INDEX_HTML, "text/html; charset=utf-8") }),
        )
        .route(
            "/ui/app.js",
            get(|| async { asset(APP_JS, "text/javascript; charset=utf-8") }),
        )
        .route(
            "/ui/app.css",
            get(|| async { asset(APP_CSS, "text/css; charset=utf-8") }),
        )
        .route("/v1/ui/overview", get(overview))
        .route("/v1/ui/metrics", get(metrics))
        .route("/v1/ui/instances/{id}/logs", get(instance_logs))
        .route("/v1/ui/tails/{kind}/{id}", get(persisted_tail))
}

fn asset(body: &'static str, content_type: &'static str) -> Response {
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::REFERRER_POLICY, "no-referrer"),
            (header::X_FRAME_OPTIONS, "DENY"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
            ),
        ],
        body,
    )
        .into_response()
}

/// The UI requires either `CLUSTER_ADMIN_TOKEN` or loopback Cloudflare Access config
/// (`CLUSTER_UI_CF_ACCESS_EMAIL` + `CLUSTER_UI_CF_ACCESS_AUD`).
async fn require_token(
    peer_ip: Option<IpAddr>,
    headers: &HeaderMap,
    st: &AdminState,
) -> Result<(), (StatusCode, &'static str)> {
    if st.auth_token.is_none() && st.cf_access.is_none() {
        return Err((
            StatusCode::SERVICE_UNAVAILABLE,
            "admin UI disabled: configure CLUSTER_ADMIN_TOKEN or Cloudflare Access",
        ));
    }
    check_ui_auth(peer_ip, headers, st)
        .await
        .map_err(|s| (s, "unauthorized"))
}

fn json_response(body: Bytes) -> Response {
    let mut resp = Body::from(body).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

/// Latest snapshot from this node's reconciler (in RAM, zero disk I/O), falling back
/// to disk cache or Postgres only before the first reconcile tick completes.
pub(crate) async fn current_snapshot(st: &AdminState) -> anyhow::Result<Arc<ClusterSnapshot>> {
    if let Some(snap) = st.agent.latest_snapshot() {
        return Ok(snap);
    }
    match st.agent.snapshot_cache.load() {
        Ok(Some(snap)) => Ok(Arc::new(snap)),
        _ => Ok(Arc::new(st.agent.store.load_snapshot().await?)),
    }
}

async fn overview(
    State(st): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_token(Some(peer.ip()), &headers, &st).await {
        return e.into_response();
    }
    // Holding the lock while building makes concurrent tabs share one query.
    let mut cache = st.ui.overview.lock().await;
    if let Some((at, body)) = cache.as_ref()
        && at.elapsed() < OVERVIEW_TTL
    {
        return json_response(body.clone());
    }
    let snap = match current_snapshot(&st).await {
        Ok(s) => s,
        Err(err) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("no cluster snapshot: {err}"),
            )
                .into_response();
        }
    };
    // Bounded: the cache lock is held meanwhile, so a stalled database must not pile up
    // every open tab's polls behind it.
    let (extras, db_error) = match tokio::time::timeout(
        Duration::from_secs(3),
        st.agent.store.admin_ui_extras(),
    )
    .await
    {
        Ok(Ok(v)) => (v, None),
        Ok(Err(err)) => (json!({}), Some(err.to_string())),
        Err(_) => (json!({}), Some("database query timed out".to_string())),
    };
    let body = Bytes::from(
        serde_json::to_vec(&build_overview(&st, snap, extras, db_error)).unwrap_or_default(),
    );
    *cache = Some((Instant::now(), body.clone()));
    json_response(body)
}

fn build_overview(
    st: &AdminState,
    snap: Arc<ClusterSnapshot>,
    mut extras: Value,
    db_error: Option<String>,
) -> Value {
    let services: Vec<Value> = snap
        .services
        .iter()
        .map(|s| {
            json!({
                "name": s.name,
                "image": s.image,
                "previous_image": s.previous_image,
                "replicas": s.replicas,
                "strategy": s.strategy,
                "active_slot": s.active_slot,
                "container_port": s.container_port,
                "health_path": s.health_path,
                "drain_seconds": s.drain_seconds,
                "deploy_timeout_seconds": s.deploy_timeout_seconds,
                "spread_across_nodes": s.spread_across_nodes,
                "cpu_weight": s.cpu_weight,
                "memory_mb": s.memory_mb,
                "scratch_mb": s.scratch_mb,
                "iam_role_arn": s.iam_role_arn,
                "depends_on": s.depends_on,
                "command": s.command,
                "env_keys": s.env.keys().collect::<Vec<_>>(),
                "secret_refs": s.secret_refs,
                "secrets_digest": s.secrets_digest,
                "config_hash": s.config_hash,
                "desired_generation": s.desired_generation,
                "updated_at": s.updated_at,
            })
        })
        .collect();
    let instances: Vec<Value> = snap
        .instances
        .iter()
        .map(|i| {
            let mut v = serde_json::to_value(i).unwrap_or_default();
            if let Some(o) = v.as_object_mut() {
                let has_tail = o.remove("log_tail").is_some_and(|t| !t.is_null());
                o.insert("has_log_tail".into(), has_tail.into());
            }
            v
        })
        .collect();
    let take =
        |extras: &mut Value, k: &str| extras.get_mut(k).map(Value::take).unwrap_or(Value::Null);
    // Prefer live node rows from `admin_ui_extras` so `last_heartbeat_at` reflects the
    // 5s heartbeat loop even when `cluster_state.revision` has not changed recently.
    let live_nodes = take(&mut extras, "nodes");
    let nodes = if live_nodes.is_array() {
        live_nodes
    } else {
        serde_json::to_value(&snap.nodes).unwrap_or(Value::Array(vec![]))
    };
    json!({
        "served_by": st.agent.config.node_id,
        "agent_version": env!("CARGO_PKG_VERSION"),
        "generated_at": Utc::now(),
        "revision": snap.revision,
        "snapshot_captured_at": snap.captured_at,
        "db_error": db_error,
        "leader": take(&mut extras, "leader"),
        "nodes": nodes,
        "services": services,
        "instances": instances,
        "routes": snap.routes,
        "recent_instances": take(&mut extras, "recent_instances"),
        "deployments": take(&mut extras, "deployments"),
        "cron_jobs": take(&mut extras, "cron_jobs"),
        "cron_runs": take(&mut extras, "cron_runs"),
        "events": take(&mut extras, "events"),
    })
}

/// Pingora route counters from every node; each node only counts the requests it proxied.
async fn metrics(
    State(st): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    if let Err(e) = require_token(Some(peer.ip()), &headers, &st).await {
        return e.into_response();
    }
    let nodes = match current_snapshot(&st).await {
        Ok(s) => s.nodes.clone(),
        Err(err) => return (StatusCode::SERVICE_UNAVAILABLE, err.to_string()).into_response(),
    };
    let token = st.auth_token.clone().unwrap_or_default();
    let fetches = nodes.into_iter().map(|node| {
        let st = st.clone();
        let token = token.clone();
        async move {
            let result = if node.id == st.agent.config.node_id {
                json!({ "ok": true, "routes": st.metrics.snapshot() })
            } else if node.status == NodeStatus::Offline {
                json!({ "ok": false, "error": "node offline" })
            } else {
                let res = st
                    .ui
                    .http
                    .get(format!("{}/v1/metrics", node.admin_base_url()))
                    .bearer_auth(&token)
                    .timeout(Duration::from_secs(2))
                    .send()
                    .await
                    .and_then(|r| r.error_for_status());
                match res {
                    Ok(r) => match r.json::<Value>().await {
                        Ok(routes) => json!({ "ok": true, "routes": routes }),
                        Err(err) => json!({ "ok": false, "error": err.to_string() }),
                    },
                    Err(err) => json!({ "ok": false, "error": err.to_string() }),
                }
            };
            (node.id, result)
        }
    });
    let per_node: serde_json::Map<String, Value> = futures_util::future::join_all(fetches)
        .await
        .into_iter()
        .collect();
    json_response(Bytes::from(
        serde_json::to_vec(&json!({ "at": Utc::now(), "nodes": per_node })).unwrap_or_default(),
    ))
}

/// Streams an instance's logs from whichever node runs it. Falls back to the
/// persisted crash tail when that node is unreachable.
async fn instance_logs(
    State(st): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<LogsQuery>,
) -> Response {
    if let Err(e) = require_token(Some(peer.ip()), &headers, &st).await {
        return e.into_response();
    }
    let tail = q.tail.min(MAX_LOG_TAIL);
    let inst = match st.agent.store.get_instance(&id).await {
        Ok(Some(i)) => i,
        Ok(None) => return StatusCode::NOT_FOUND.into_response(),
        Err(err) => return (StatusCode::SERVICE_UNAVAILABLE, err.to_string()).into_response(),
    };
    if inst.node_id == st.agent.config.node_id {
        return text_stream(local_logs(&st, inst, tail, q.follow).await);
    }
    let node = current_snapshot(&st)
        .await
        .ok()
        .and_then(|s| s.nodes.iter().find(|n| n.id == inst.node_id).cloned());
    if let Some(node) = node.filter(|n| n.status != NodeStatus::Offline) {
        let mut req = st
            .ui
            .http
            .get(format!(
                "{}/v1/instances/{}/logs",
                node.admin_base_url(),
                inst.id
            ))
            .query(&[("tail", tail.to_string()), ("follow", q.follow.to_string())])
            .bearer_auth(st.auth_token.as_deref().unwrap_or_default());
        if !q.follow {
            req = req.timeout(Duration::from_secs(10));
        }
        if let Ok(resp) = req.send().await.and_then(|r| r.error_for_status()) {
            return text_stream(Body::from_stream(resp.bytes_stream()).into_response());
        }
    }
    let fallback = inst.log_tail.unwrap_or_else(|| {
        format!(
            "(node {} is unreachable and no crash log tail was saved)\n",
            inst.node_id
        )
    });
    text_stream(Body::from(fallback).into_response())
}

fn text_stream(mut resp: Response) -> Response {
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    // Stops proxies such as cloudflared from buffering followed logs.
    h.insert("x-accel-buffering", HeaderValue::from_static("no"));
    resp
}

/// Saved failure log tail of a deployment (`deployment`) or cron run (`cron_run`).
async fn persisted_tail(
    State(st): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path((kind, id)): Path<(String, i64)>,
) -> Response {
    if let Err(e) = require_token(Some(peer.ip()), &headers, &st).await {
        return e.into_response();
    }
    match st.agent.store.persisted_log_tail(&kind, id).await {
        Ok(tail) => text_stream(Body::from(tail.unwrap_or_default()).into_response()),
        Err(err) => (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
    }
}
