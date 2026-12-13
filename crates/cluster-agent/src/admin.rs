use crate::cron_runner::CronRunner;
use crate::reconciler::Agent;
use axum::Router;
use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{ConnectInfo, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use chrono::Utc;
use cluster_proxy::RouteMetrics;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Debug, Clone)]
pub struct CfAccessConfig {
    pub allowed_email: String,
    pub aud: String,
}

#[derive(Clone)]
pub struct AdminState {
    pub agent: Arc<Agent>,
    pub cron: Arc<CronRunner>,
    pub metrics: Arc<RouteMetrics>,
    pub auth_token: Option<String>,
    pub cf_access: Option<CfAccessConfig>,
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

/// Requires the bearer `CLUSTER_ADMIN_TOKEN`. Without a configured token, only loopback
/// callers are allowed: the admin port binds every interface, so an unset token must not
/// open `exec` and secret syncs to the whole VPC.
pub(crate) fn check_auth(
    peer_ip: Option<IpAddr>,
    headers: &HeaderMap,
    expected: &Option<String>,
) -> Result<(), StatusCode> {
    let Some(token) = expected else {
        return if peer_ip.is_some_and(|ip| ip.is_loopback()) {
            Ok(())
        } else {
            Err(StatusCode::UNAUTHORIZED)
        };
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

/// Authorizes Admin UI endpoints (read-only views plus `secrets/sync` and `cron/run`) via
/// either the bearer `CLUSTER_ADMIN_TOKEN` OR verified Cloudflare Access headers forwarded
/// by local `cloudflared` strictly over loopback (never used for `exec`, raw `logs`, or `metrics`).
pub(crate) fn check_ui_auth(
    peer_ip: Option<IpAddr>,
    headers: &HeaderMap,
    st: &AdminState,
) -> Result<(), StatusCode> {
    authorize_ui_request(
        peer_ip,
        headers,
        &st.auth_token,
        &st.cf_access,
        Utc::now().timestamp(),
    )
}

fn authorize_ui_request(
    peer_ip: Option<IpAddr>,
    headers: &HeaderMap,
    auth_token: &Option<String>,
    cf_access: &Option<CfAccessConfig>,
    now_unix: i64,
) -> Result<(), StatusCode> {
    if auth_token.is_some() && check_auth(peer_ip, headers, auth_token).is_ok() {
        return Ok(());
    }
    if let Some(cfg) = cf_access {
        if peer_ip.is_some_and(|ip| ip.is_loopback()) {
            if check_cf_access_headers(headers, cfg, now_unix) {
                return Ok(());
            }
        } else if headers.contains_key("cf-access-jwt-assertion")
            || extract_cookie(headers, "CF_Authorization").is_some()
        {
            tracing::warn!(
                ?peer_ip,
                "rejected CF Access UI request from non-loopback peer"
            );
        }
    }
    Err(StatusCode::UNAUTHORIZED)
}

fn check_cf_access_headers(headers: &HeaderMap, cfg: &CfAccessConfig, now_unix: i64) -> bool {
    // If Cloudflare forwarded the convenience email header, ensure it matches.
    if let Some(email_hdr) = headers
        .get("cf-access-authenticated-user-email")
        .and_then(|v| v.to_str().ok())
        && !email_hdr.trim().eq_ignore_ascii_case(&cfg.allowed_email)
    {
        tracing::warn!("rejected CF Access UI request: email header mismatch");
        return false;
    }

    // Authoritative JWT comes from `Cf-Access-Jwt-Assertion` (or `CF_Authorization` cookie).
    // Local `cloudflared` on loopback with `originRequest.access.required = true` has already
    // cryptographically verified the RS256 signature and teamName against Cloudflare JWKS.
    let jwt_owned: Option<String> = headers
        .get("cf-access-jwt-assertion")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or_else(|| extract_cookie(headers, "CF_Authorization"));
    let Some(jwt) = jwt_owned.as_deref() else {
        return false;
    };
    let mut parts = jwt.split('.');
    let (Some(_hdr), Some(payload_b64), Some(sig), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        tracing::warn!("rejected CF Access UI request: malformed JWT structure");
        return false;
    };
    if sig.is_empty() {
        tracing::warn!("rejected CF Access UI request: empty JWT signature");
        return false;
    }
    let Some(payload_bytes) = decode_base64url(payload_b64) else {
        tracing::warn!("rejected CF Access UI request: invalid JWT base64url payload");
        return false;
    };
    let Ok(claims) = serde_json::from_slice::<serde_json::Value>(&payload_bytes) else {
        tracing::warn!("rejected CF Access UI request: invalid JWT JSON payload");
        return false;
    };
    let Some(claim_email) = claims.get("email").and_then(|v| v.as_str()) else {
        tracing::warn!("rejected CF Access UI request: JWT missing email claim");
        return false;
    };
    if !claim_email.eq_ignore_ascii_case(&cfg.allowed_email) {
        tracing::warn!("rejected CF Access UI request: JWT email claim mismatch");
        return false;
    }
    let Some(exp) = claims.get("exp").and_then(|v| v.as_i64()) else {
        tracing::warn!("rejected CF Access UI request: JWT missing exp claim");
        return false;
    };
    if exp <= now_unix {
        tracing::warn!("rejected CF Access UI request: JWT expired");
        return false;
    }
    let aud_ok = match claims.get("aud") {
        Some(serde_json::Value::String(s)) => s == &cfg.aud,
        Some(serde_json::Value::Array(arr)) => arr.iter().any(|v| v.as_str() == Some(&cfg.aud)),
        _ => false,
    };
    if !aud_ok {
        tracing::warn!("rejected CF Access UI request: JWT aud claim mismatch");
    }
    aud_ok
}

fn extract_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    let raw = headers.get("cookie")?.to_str().ok()?;
    for pair in raw.split(';') {
        if let Some((k, v)) = pair.trim().split_once('=')
            && k.trim() == name
            && !v.trim().is_empty()
        {
            return Some(v.trim().to_string());
        }
    }
    None
}

fn decode_base64url(input: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity((input.len() * 3) / 4);
    let mut buf = 0u32;
    let mut bits = 0u8;
    for b in input.bytes() {
        if b == b'=' {
            break;
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'-' | b'+' => 62,
            b'_' | b'/' => 63,
            _ => return None,
        };
        buf = (buf << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    Some(out)
}

/// Authorizes the two write actions the UI offers (`secrets/sync`, `cron/run`): the
/// bearer token or Cloudflare Access, or loopback only when neither is configured.
fn check_action_auth(
    peer_ip: IpAddr,
    headers: &HeaderMap,
    st: &AdminState,
) -> Result<(), StatusCode> {
    if st.auth_token.is_none() && st.cf_access.is_none() {
        return check_auth(Some(peer_ip), headers, &None);
    }
    check_ui_auth(Some(peer_ip), headers, st)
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
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, StatusCode> {
    check_auth(Some(peer.ip()), &headers, &st.auth_token)?;
    Ok(axum::Json(st.metrics.snapshot()))
}

async fn handle_logs(
    State(st): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    Query(q): Query<LogsQuery>,
) -> Result<impl IntoResponse, StatusCode> {
    check_auth(Some(peer.ip()), &headers, &st.auth_token)?;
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
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(instance_id): Path<String>,
    Query(q): Query<ExecQuery>,
    ws: WebSocketUpgrade,
) -> Result<impl IntoResponse, StatusCode> {
    check_auth(Some(peer.ip()), &headers, &st.auth_token)?;
    let inst = st
        .agent
        .store
        .get_instance(&instance_id)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        .filter(|i| i.status.is_live() && i.node_id == st.agent.config.node_id)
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
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<SyncSecretsQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    check_action_auth(peer.ip(), &headers, &st).map_err(|s| (s, String::new()))?;
    let updated = st
        .agent
        .sync_secrets_once(q.service.as_deref())
        .await
        .map_err(|err| {
            tracing::error!(error = format!("{err:#}"), "secrets sync failed");
            (StatusCode::INTERNAL_SERVER_ERROR, format!("{err:#}"))
        })?;
    Ok(axum::Json(json!({ "updated_services": updated })))
}

async fn handle_cron_run(
    State(st): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, StatusCode> {
    check_action_auth(peer.ip(), &headers, &st)?;
    let started = st
        .cron
        .run_now(&name)
        .await
        .map_err(|err| {
            tracing::error!(cron_job = %name, error = format!("{err:#}"), "manual cron run failed");
            StatusCode::INTERNAL_SERVER_ERROR
        })?
        .ok_or(StatusCode::NOT_FOUND)?;
    Ok(axum::Json(json!({ "started": started, "cron_job": name })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn make_jwt(payload: &serde_json::Value) -> String {
        fn b64url(data: &[u8]) -> String {
            const TABLE: &[u8; 64] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
            let mut out = String::new();
            let mut i = 0;
            while i < data.len() {
                let b0 = data[i];
                let b1 = if i + 1 < data.len() { data[i + 1] } else { 0 };
                let b2 = if i + 2 < data.len() { data[i + 2] } else { 0 };
                let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
                out.push(TABLE[((n >> 18) & 63) as usize] as char);
                out.push(TABLE[((n >> 12) & 63) as usize] as char);
                if i + 1 < data.len() {
                    out.push(TABLE[((n >> 6) & 63) as usize] as char);
                }
                if i + 2 < data.len() {
                    out.push(TABLE[(n & 63) as usize] as char);
                }
                i += 3;
            }
            out
        }
        format!(
            "{}.{}.fakesig",
            b64url(br#"{"alg":"RS256"}"#),
            b64url(&serde_json::to_vec(payload).unwrap())
        )
    }

    #[test]
    fn cf_access_checks_email_aud_and_expiry() {
        let cfg = CfAccessConfig {
            allowed_email: "contact@josevalerio.com".into(),
            aud: "aud-123".into(),
        };
        let now = 1_800_000_000;

        let mut hdrs = HeaderMap::new();
        hdrs.insert(
            "cf-access-authenticated-user-email",
            HeaderValue::from_static("Contact@JoseValerio.com"),
        );
        hdrs.insert(
            "cf-access-jwt-assertion",
            HeaderValue::from_str(&make_jwt(&json!({
                "email": "contact@josevalerio.com",
                "aud": ["aud-123"],
                "exp": now + 600
            })))
            .unwrap(),
        );
        assert!(check_cf_access_headers(&hdrs, &cfg, now));

        // Expired token rejected
        hdrs.insert(
            "cf-access-jwt-assertion",
            HeaderValue::from_str(&make_jwt(&json!({
                "email": "contact@josevalerio.com",
                "aud": ["aud-123"],
                "exp": now - 1
            })))
            .unwrap(),
        );
        assert!(!check_cf_access_headers(&hdrs, &cfg, now));

        // Wrong audience rejected
        hdrs.insert(
            "cf-access-jwt-assertion",
            HeaderValue::from_str(&make_jwt(&json!({
                "email": "contact@josevalerio.com",
                "aud": ["other-app"],
                "exp": now + 600
            })))
            .unwrap(),
        );
        assert!(!check_cf_access_headers(&hdrs, &cfg, now));

        // Wrong email rejected
        hdrs.insert(
            "cf-access-authenticated-user-email",
            HeaderValue::from_static("attacker@example.com"),
        );
        hdrs.insert(
            "cf-access-jwt-assertion",
            HeaderValue::from_str(&make_jwt(&json!({
                "email": "attacker@example.com",
                "aud": ["aud-123"],
                "exp": now + 600
            })))
            .unwrap(),
        );
        assert!(!check_cf_access_headers(&hdrs, &cfg, now));
    }

    #[test]
    fn ui_auth_restricts_cf_access_to_loopback_peers() {
        let cfg = Some(CfAccessConfig {
            allowed_email: "contact@josevalerio.com".into(),
            aud: "aud-123".into(),
        });
        let token = Some("secret-admin-token".to_string());
        let now = 1_800_000_000;
        let jwt = make_jwt(&json!({
            "email": "contact@josevalerio.com",
            "aud": ["aud-123"],
            "exp": now + 600
        }));

        // JWT-only header (no Cf-Access-Authenticated-User-Email) succeeds on loopback.
        let mut cf_hdrs = HeaderMap::new();
        cf_hdrs.insert(
            "cf-access-jwt-assertion",
            HeaderValue::from_str(&jwt).unwrap(),
        );
        assert_eq!(
            authorize_ui_request(
                Some("127.0.0.1".parse().unwrap()),
                &cf_hdrs,
                &token,
                &cfg,
                now
            ),
            Ok(())
        );
        // Same CF Access JWT from VPC peer or container subnet is rejected.
        assert_eq!(
            authorize_ui_request(
                Some("10.20.0.245".parse().unwrap()),
                &cf_hdrs,
                &token,
                &cfg,
                now
            ),
            Err(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(
            authorize_ui_request(
                Some("10.88.0.5".parse().unwrap()),
                &cf_hdrs,
                &token,
                &cfg,
                now
            ),
            Err(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(
            authorize_ui_request(None, &cf_hdrs, &token, &cfg, now),
            Err(StatusCode::UNAUTHORIZED)
        );

        // CF_Authorization cookie fallback works on loopback, rejected off loopback.
        let mut cookie_hdrs = HeaderMap::new();
        cookie_hdrs.insert(
            "cookie",
            HeaderValue::from_str(&format!("CF_Authorization={jwt}")).unwrap(),
        );
        assert_eq!(
            authorize_ui_request(
                Some("::1".parse().unwrap()),
                &cookie_hdrs,
                &token,
                &cfg,
                now
            ),
            Ok(())
        );
        assert_eq!(
            authorize_ui_request(
                Some("10.20.1.11".parse().unwrap()),
                &cookie_hdrs,
                &token,
                &cfg,
                now
            ),
            Err(StatusCode::UNAUTHORIZED)
        );

        // Bearer token works from VPC peer IP (used for peer metrics/log proxying).
        let mut bearer_hdrs = HeaderMap::new();
        bearer_hdrs.insert(
            "authorization",
            HeaderValue::from_static("Bearer secret-admin-token"),
        );
        assert_eq!(
            authorize_ui_request(
                Some("10.20.0.245".parse().unwrap()),
                &bearer_hdrs,
                &token,
                &cfg,
                now
            ),
            Ok(())
        );

        // Without a configured token, raw admin endpoints (exec, logs) accept loopback only.
        let empty = HeaderMap::new();
        assert_eq!(
            check_auth(Some("127.0.0.1".parse().unwrap()), &empty, &None),
            Ok(())
        );
        assert_eq!(
            check_auth(Some("10.20.0.245".parse().unwrap()), &bearer_hdrs, &None),
            Err(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(
            check_auth(Some("127.0.0.1".parse().unwrap()), &empty, &token),
            Err(StatusCode::UNAUTHORIZED)
        );
    }
}
