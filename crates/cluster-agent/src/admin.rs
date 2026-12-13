use crate::cron_runner::CronRunner;
use crate::reconciler::Agent;
use axum::Router;
use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use cluster_proxy::RouteMetrics;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone)]
pub struct AdminState {
    pub agent: Arc<Agent>,
    pub cron: Arc<CronRunner>,
    pub metrics: Arc<RouteMetrics>,
    pub auth_token: Option<String>,
    pub ui: Arc<crate::ui::UiState>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct LogsQuery {
    #[serde(default = "default_tail")]
    pub tail: usize,
    #[serde(default)]
    pub follow: bool,
}

fn default_tail() -> usize {
    100
}

#[derive(Debug, Deserialize)]
struct ExecQuery {
    #[serde(default = "default_cmd")]
    cmd: String,
    #[serde(default = "default_true")]
    tty: bool,
}

fn default_cmd() -> String {
    "/bin/sh".to_string()
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Deserialize)]
struct SyncSecretsQuery {
    service: Option<String>,
}

pub fn build_admin_router(state: AdminState) -> Router {
    Router::new()
        .route("/healthz", get(handle_healthz))
        .route("/v1/metrics", get(handle_metrics))
        .route("/v1/instances/{id}/logs", get(handle_logs))
        .route("/v1/instances/{id}/exec", get(handle_exec))
        .route("/v1/secrets/sync", post(handle_secrets_sync))
        .route("/v1/cron/{name}/run", post(handle_cron_run))
        .merge(crate::ui::router())
        .with_state(state)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

pub(crate) fn check_auth(headers: &HeaderMap, expected: &Option<String>) -> Result<(), StatusCode> {
    let Some(token) = expected else {
        return Ok(());
    };
    let provided = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .unwrap_or("");
    if constant_time_eq(provided.as_bytes(), token.as_bytes()) {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

async fn handle_healthz(State(st): State<AdminState>) -> impl IntoResponse {
    let rev = st.agent.routing_table.load().revision;
    axum::Json(json!({
        "ok": true,
        "node_id": st.agent.config.node_id,
        "revision": rev,
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn handle_metrics(
    State(st): State<AdminState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, StatusCode> {
    check_auth(&headers, &st.auth_token)?;
    Ok(axum::Json(st.metrics.snapshot()))
}

async fn handle_logs(
    State(st): State<AdminState>,
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    Query(q): Query<LogsQuery>,
) -> Result<impl IntoResponse, StatusCode> {
    check_auth(&headers, &st.auth_token)?;
    let inst = st
        .agent
        .store
        .get_instance(&instance_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(local_logs(&st, inst, q.tail, q.follow).await)
}

/// Streams a container's logs from this node's runtime, falling back to the
/// persisted log tail once the container is gone.
pub(crate) async fn local_logs(
    st: &AdminState,
    inst: cluster_core::Instance,
    tail: usize,
    follow: bool,
) -> axum::response::Response {
    let Some(cid) = inst.container_id else {
        return Body::from(inst.log_tail.unwrap_or_default()).into_response();
    };
    match st.agent.runtime.stream_logs(&cid, tail, follow).await {
        Ok(stream) => Body::from_stream(stream).into_response(),
        Err(_) => Body::from(inst.log_tail.unwrap_or_default()).into_response(),
    }
}

async fn handle_exec(
    State(st): State<AdminState>,
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    Query(q): Query<ExecQuery>,
    ws: WebSocketUpgrade,
) -> Result<impl IntoResponse, StatusCode> {
    check_auth(&headers, &st.auth_token)?;
    let instances = st
        .agent
        .store
        .list_instances(None, true)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let inst = instances
        .into_iter()
        .find(|i| i.id == instance_id)
        .ok_or(StatusCode::NOT_FOUND)?;
    let cid = inst.container_id.ok_or(StatusCode::CONFLICT)?;
    let cmd: Vec<String> = serde_json::from_str(&q.cmd)
        .unwrap_or_else(|_| q.cmd.split_whitespace().map(ToString::to_string).collect());

    Ok(ws.on_upgrade(move |socket| run_exec_ws(socket, st, cid, cmd, q.tty)))
}

async fn run_exec_ws(
    socket: WebSocket,
    st: AdminState,
    container_id: String,
    cmd: Vec<String>,
    tty: bool,
) {
    let Ok(mut streams) = st
        .agent
        .runtime
        .exec_interactive(&container_id, cmd, tty)
        .await
    else {
        return;
    };
    let (mut ws_tx, mut ws_rx) = socket.split();

    let out_task = tokio::spawn(async move {
        let mut buf = [0u8; 4096];
        loop {
            match streams.output.read(&mut buf).await {
                Ok(0) | Err(_) => break,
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
        let _ = ws_tx.close().await;
    });

    let in_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = ws_rx.next().await {
            match msg {
                Message::Binary(b) => {
                    if streams.input.write_all(&b).await.is_err() {
                        break;
                    }
                    let _ = streams.input.flush().await;
                }
                Message::Text(t) => {
                    if streams.input.write_all(t.as_bytes()).await.is_err() {
                        break;
                    }
                    let _ = streams.input.flush().await;
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    });

    let _ = tokio::join!(out_task, in_task);
}

async fn handle_secrets_sync(
    State(st): State<AdminState>,
    headers: HeaderMap,
    Query(q): Query<SyncSecretsQuery>,
) -> Result<impl IntoResponse, StatusCode> {
    check_auth(&headers, &st.auth_token)?;
    let updated = st
        .agent
        .sync_secrets_once(q.service.as_deref())
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(axum::Json(json!({ "updated_services": updated })))
}

async fn handle_cron_run(
    State(st): State<AdminState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, StatusCode> {
    check_auth(&headers, &st.auth_token)?;
    let started = st
        .cron
        .run_now(&name)
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(axum::Json(json!({ "started": started, "cron_job": name })))
}
