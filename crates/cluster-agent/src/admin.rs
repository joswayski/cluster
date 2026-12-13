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
use cluster_runtime::stats;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::json;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Cloudflare Access settings for the admin UI. JWTs are verified against the team's
/// published RS256 signing keys, fetched from `https://<team>/cdn-cgi/access/certs`.
#[derive(Debug, Clone)]
pub struct CfAccessConfig {
    pub allowed_email: String,
    pub aud: String,
    /// Team domain such as `myteam.cloudflareaccess.com`. When set, only tokens issued by
    /// this team are accepted; otherwise any `*.cloudflareaccess.com` issuer may sign, and
    /// the `aud` check (an application tag Cloudflare generates) ties the token to this app.
    pub team_domain: Option<String>,
    keys: Arc<AccessKeyCache>,
}

impl CfAccessConfig {
    pub fn new(allowed_email: String, aud: String, team_domain: Option<String>) -> Self {
        let team_domain = team_domain
            .map(|t| {
                t.trim()
                    .trim_start_matches("https://")
                    .trim_end_matches('/')
                    .to_ascii_lowercase()
            })
            .filter(|t| !t.is_empty());
        Self {
            allowed_email,
            aud,
            team_domain,
            keys: Arc::default(),
        }
    }
}

#[derive(Debug, Clone)]
struct RsaPublicKey {
    n: Vec<u8>,
    e: Vec<u8>,
}

#[derive(Debug)]
struct IssuerKeys {
    fetched_at: std::time::Instant,
    by_kid: std::collections::HashMap<String, RsaPublicKey>,
}

/// Per-issuer cache of Cloudflare Access signing keys. Keys are refetched hourly, or when
/// a token names an unknown key id (rotation), at most once every 30 seconds.
#[derive(Debug)]
struct AccessKeyCache {
    http: reqwest::Client,
    issuers: tokio::sync::Mutex<std::collections::HashMap<String, IssuerKeys>>,
}

impl Default for AccessKeyCache {
    fn default() -> Self {
        Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(5))
                .build()
                .expect("valid reqwest client"),
            issuers: Default::default(),
        }
    }
}

impl AccessKeyCache {
    async fn key(&self, issuer: &str, kid: &str) -> Option<RsaPublicKey> {
        const MAX_AGE: std::time::Duration = std::time::Duration::from_secs(3600);
        const MIN_REFETCH: std::time::Duration = std::time::Duration::from_secs(30);
        // Held across the fetch so concurrent requests share one download.
        let mut issuers = self.issuers.lock().await;
        if let Some(cached) = issuers.get(issuer) {
            let age = cached.fetched_at.elapsed();
            match cached.by_kid.get(kid) {
                Some(key) if age < MAX_AGE => return Some(key.clone()),
                None if age < MIN_REFETCH => return None,
                _ => {}
            }
        }
        let url = format!("{issuer}/cdn-cgi/access/certs");
        let fetched = match self.http.get(&url).send().await {
            Ok(resp) => match resp.error_for_status() {
                Ok(resp) => resp
                    .json::<serde_json::Value>()
                    .await
                    .map_err(|e| e.to_string()),
                Err(err) => Err(err.to_string()),
            },
            Err(err) => Err(err.to_string()),
        };
        let body = match fetched {
            Ok(body) => body,
            Err(err) => {
                tracing::warn!(%url, error = %err, "failed to fetch Cloudflare Access signing keys");
                // Remember the failure (keeping any keys we had) so a flood of tokens naming
                // this issuer waits out the refetch interval instead of fetching every time.
                let entry = issuers
                    .entry(issuer.to_string())
                    .or_insert_with(|| IssuerKeys {
                        fetched_at: std::time::Instant::now(),
                        by_kid: Default::default(),
                    });
                entry.fetched_at = std::time::Instant::now();
                return entry.by_kid.get(kid).cloned();
            }
        };
        // Tokens choose their issuer before their signature is checked, so bound the cache.
        if issuers.len() >= 16 && !issuers.contains_key(issuer) {
            issuers.clear();
        }
        let by_kid = body
            .get("keys")
            .and_then(|k| k.as_array())
            .into_iter()
            .flatten()
            .filter(|k| k.get("kty").and_then(|v| v.as_str()) == Some("RSA"))
            .filter_map(|k| {
                Some((
                    k.get("kid")?.as_str()?.to_string(),
                    RsaPublicKey {
                        n: decode_base64url(k.get("n")?.as_str()?)?,
                        e: decode_base64url(k.get("e")?.as_str()?)?,
                    },
                ))
            })
            .collect();
        let entry = IssuerKeys {
            fetched_at: std::time::Instant::now(),
            by_kid,
        };
        let key = entry.by_kid.get(kid).cloned();
        issuers.insert(issuer.to_string(), entry);
        key
    }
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
        .route("/v1/stats", get(handle_stats))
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

/// The admin token, unless unset or empty.
fn configured_token(token: &Option<String>) -> Option<&str> {
    token.as_deref().filter(|t| !t.is_empty())
}

/// Requires the bearer `CLUSTER_ADMIN_TOKEN`. Without a configured token, only loopback
/// callers are allowed: the admin port binds every interface, so an unset token must not
/// open `exec` and secret syncs to the whole VPC.
pub(crate) fn check_auth(
    peer_ip: Option<IpAddr>,
    headers: &HeaderMap,
    expected: &Option<String>,
) -> Result<(), StatusCode> {
    let Some(token) = configured_token(expected) else {
        // `::ffff:127.0.0.1` is loopback too when the admin API listens on `[::]`.
        return if peer_ip.is_some_and(|ip| ip.to_canonical().is_loopback()) {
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
/// either the bearer `CLUSTER_ADMIN_TOKEN` OR a signature-verified Cloudflare Access JWT
/// forwarded by local `cloudflared` strictly over loopback (never used for `exec`, raw
/// `logs`, or `metrics`).
pub(crate) async fn check_ui_auth(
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
    .await
}

async fn authorize_ui_request(
    peer_ip: Option<IpAddr>,
    headers: &HeaderMap,
    auth_token: &Option<String>,
    cf_access: &Option<CfAccessConfig>,
    now_unix: i64,
) -> Result<(), StatusCode> {
    if configured_token(auth_token).is_some() && check_auth(peer_ip, headers, auth_token).is_ok() {
        return Ok(());
    }
    if let Some(cfg) = cf_access {
        // `::ffff:127.0.0.1` is loopback too when the admin API listens on `[::]`.
        if peer_ip.is_some_and(|ip| ip.to_canonical().is_loopback()) {
            if check_cf_access_headers(headers, cfg, now_unix).await {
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

async fn check_cf_access_headers(headers: &HeaderMap, cfg: &CfAccessConfig, now_unix: i64) -> bool {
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
    // Its signature is verified here too: any local process (an SSH tunnel, `tailscale
    // serve`, another program on the host) can also reach the loopback listener.
    let jwt_owned: Option<String> = headers
        .get("cf-access-jwt-assertion")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or_else(|| extract_cookie(headers, "CF_Authorization"));
    let Some(jwt) = jwt_owned.as_deref() else {
        return false;
    };
    let mut parts = jwt.split('.');
    let (Some(header_b64), Some(payload_b64), Some(sig_b64), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        tracing::warn!("rejected CF Access UI request: malformed JWT structure");
        return false;
    };
    let Some(sig) = decode_base64url(sig_b64).filter(|s| !s.is_empty()) else {
        tracing::warn!("rejected CF Access UI request: missing JWT signature");
        return false;
    };
    let header: Option<serde_json::Value> =
        decode_base64url(header_b64).and_then(|b| serde_json::from_slice(&b).ok());
    let Some(kid) = header
        .as_ref()
        .filter(|h| h.get("alg").and_then(|v| v.as_str()) == Some("RS256"))
        .and_then(|h| h.get("kid"))
        .and_then(|v| v.as_str())
    else {
        tracing::warn!("rejected CF Access UI request: JWT header is not RS256 with a key id");
        return false;
    };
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
    if claims
        .get("nbf")
        .and_then(|v| v.as_i64())
        .is_some_and(|nbf| nbf > now_unix + 60)
    {
        tracing::warn!("rejected CF Access UI request: JWT not valid yet");
        return false;
    }
    let aud_ok = match claims.get("aud") {
        Some(serde_json::Value::String(s)) => s == &cfg.aud,
        Some(serde_json::Value::Array(arr)) => arr.iter().any(|v| v.as_str() == Some(&cfg.aud)),
        _ => false,
    };
    if !aud_ok {
        tracing::warn!("rejected CF Access UI request: JWT aud claim mismatch");
        return false;
    }
    let Some(issuer) = claims
        .get("iss")
        .and_then(|v| v.as_str())
        .and_then(|iss| access_issuer(iss, cfg.team_domain.as_deref()))
    else {
        tracing::warn!(
            "rejected CF Access UI request: JWT issuer is not the Cloudflare Access team"
        );
        return false;
    };
    let Some(key) = cfg.keys.key(&issuer, kid).await else {
        tracing::warn!("rejected CF Access UI request: unknown JWT signing key");
        return false;
    };
    let signing_input = &jwt[..header_b64.len() + 1 + payload_b64.len()];
    let verified = ring::signature::RsaPublicKeyComponents {
        n: &key.n,
        e: &key.e,
    }
    .verify(
        &ring::signature::RSA_PKCS1_2048_8192_SHA256,
        signing_input.as_bytes(),
        &sig,
    )
    .is_ok();
    if !verified {
        tracing::warn!("rejected CF Access UI request: invalid JWT signature");
    }
    verified
}

/// Returns the issuer URL to fetch signing keys from, if `iss` is a Cloudflare Access team
/// domain (`https://<team>.cloudflareaccess.com`) and matches the pinned team, if any.
fn access_issuer(iss: &str, pinned_team: Option<&str>) -> Option<String> {
    let host = iss.strip_prefix("https://")?.trim_end_matches('/');
    let team = host.strip_suffix(".cloudflareaccess.com")?;
    let valid_label =
        !team.is_empty() && team.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
    if !valid_label || pinned_team.is_some_and(|p| !p.eq_ignore_ascii_case(host)) {
        return None;
    }
    Some(format!("https://{}", host.to_ascii_lowercase()))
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
/// bearer token or Cloudflare Access, or loopback only when neither is configured. A
/// request authorized by Cloudflare Access (a browser session) must also send the
/// `X-Cluster-UI` header, which a cross-site form post cannot set, so another site can't
/// trigger these actions.
async fn check_action_auth(
    peer_ip: IpAddr,
    headers: &HeaderMap,
    st: &AdminState,
) -> Result<(), StatusCode> {
    let has_token = configured_token(&st.auth_token).is_some();
    if !has_token && st.cf_access.is_none() {
        return check_auth(Some(peer_ip), headers, &None);
    }
    check_ui_auth(Some(peer_ip), headers, st).await?;
    let bearer = has_token && check_auth(None, headers, &st.auth_token).is_ok();
    if !bearer && !headers.contains_key("x-cluster-ui") {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(())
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

/// CPU and memory of this node and each live instance on it. CPU is measured over
/// `STATS_SAMPLE`, so the request takes that long.
async fn handle_stats(
    State(st): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, StatusCode> {
    const STATS_SAMPLE: std::time::Duration = std::time::Duration::from_millis(500);
    check_auth(Some(peer.ip()), &headers, &st.auth_token)?;
    let snap = crate::ui::current_snapshot(&st)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let instances: Vec<(&cluster_core::Instance, &str)> = snap
        .instances
        .iter()
        .filter(|i| i.node_id == st.agent.config.node_id && i.status.is_live())
        .filter_map(|i| Some((i, i.container_id.as_deref()?)))
        .collect();
    let proc_root = std::path::Path::new("/proc");
    let runtime = &st.agent.runtime;
    let sample = || async {
        let at = std::time::Instant::now();
        let host = stats::read_host_cpu(proc_root);
        let containers = futures_util::future::join_all(
            instances
                .iter()
                .map(|(_, cid)| runtime.container_stats(cid)),
        )
        .await;
        (at, host, containers)
    };
    let (start, host_before, before) = sample().await;
    tokio::time::sleep(STATS_SAMPLE).await;
    let (end, host_after, after) = sample().await;
    let elapsed_usec = end.duration_since(start).as_micros() as u64;

    let instances: Vec<_> = instances
        .iter()
        .zip(before.iter().zip(&after))
        .map(|((inst, cid), (before, after))| {
            let cpu_percent = before
                .zip(*after)
                .map(|(b, a)| stats::cpu_percent(b.cpu_usage_usec, a.cpu_usage_usec, elapsed_usec));
            json!({
                "instance_id": inst.id,
                "service": inst.service_name,
                "container_id": cid,
                "cpu_percent": cpu_percent,
                "memory_bytes": after.map(|a| a.memory_bytes),
                "memory_limit_bytes": after.and_then(|a| a.memory_limit_bytes),
            })
        })
        .collect();
    let memory = stats::read_host_memory(proc_root);
    Ok(axum::Json(json!({
        "node_id": st.agent.config.node_id,
        "cpu_percent": host_before.zip(host_after).map(|(b, a)| b.percent_until(&a)),
        "memory_used_bytes": memory.map(|(used, _)| used),
        "memory_total_bytes": memory.map(|(_, total)| total),
        "instances": instances,
    })))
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

    let mut out_task = tokio::spawn(async move {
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

    let mut in_task = tokio::spawn(async move {
        while let Some(Ok(msg)) = ws_rx.next().await {
            match msg {
                // An empty binary message means the client's stdin ended: pass EOF on
                // and keep the session open until the process's output ends.
                Message::Binary(b) if b.is_empty() => {
                    let _ = streams.input.shutdown().await;
                }
                // After the process stops reading stdin, keep the session open (only Close
                // or a disconnect ends it) so its last output still reaches the client.
                Message::Binary(b) => {
                    if streams.input.write_all(&b).await.is_ok() {
                        let _ = streams.input.flush().await;
                    }
                }
                Message::Text(t) => {
                    if streams.input.write_all(t.as_bytes()).await.is_ok() {
                        let _ = streams.input.flush().await;
                    }
                }
                Message::Close(_) => break,
                _ => {}
            }
        }
    });

    // Whichever side ends first ends the session. Waiting for both would keep a quiet
    // process (such as `tail -f`) and its output reader alive forever after the client
    // disconnects; aborting drops the exec streams, which ends the process.
    tokio::select! {
        _ = &mut out_task => in_task.abort(),
        _ = &mut in_task => out_task.abort(),
    }
}

async fn handle_secrets_sync(
    State(st): State<AdminState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Query(q): Query<SyncSecretsQuery>,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    check_action_auth(peer.ip(), &headers, &st)
        .await
        .map_err(|s| (s, String::new()))?;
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
    check_action_auth(peer.ip(), &headers, &st).await?;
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

    /// Test-only RSA key (PKCS#8 DER); it signs tokens no real issuer trusts.
    const TEST_ONLY_RSA_PKCS8: &str = "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQDf5Skf7xK/vTX0tWE97YekWLftgBRTVCrHlYhOm3Tvv9a+D9ImcJbQa1AJF+/tGvQNLyhPmDW7v9Pc5LppBqzJ1nWepPYNAGMiY9umr82ic0eb+dCLsDw1klrdu9oyTPa5v6GqsymneQAz9aKRCBnQHVwQaDfzq5b3S5S2cLLAJlAwnIi2EUQNLLu0QUxpvYVo9+5v4nIcu8iC5Q5W6e6QCShvb9LgVgLiXEUlNBQ5GftG7ZqR14Dz3nOUPaOOrp7cPUwwqsYRMf64W4Bbcct+2+zpRPempj1n4ie9tCzrElx8G89dnaJycpv0V6AiSyxNiBBghrNBLDvxZ/a+DtWVAgMBAAECggEAAT9CqbMxEn+FiTCiuRKhC0pxlOuswsNV2MHvD3rZMfGWM5To4yoy7ZVE5RXj6V72p3+Zs2GdtY0PH6O5m7mEqDwQcHmNwMJVBTYQXTHqT7hhqfUpClqDXBHwwy0l66xCtexuj/ZB+KOzlaIk2/zEnApKMGYdqsKRyJDCKhKIiiz+JuEgnm5dxx5D9gy8wl1Dp1ThMz9GH/eT7o26exE3kzRpywotzaWq1rz4usvXkos8dTWF1BlnYke+UG0HhfpxFUEmVA1+1QHa5TE0bG/RQpacBz5EncLH1F/eFFzwXeMwSTRLIA/PN0PHE8dg0WqBZDSGZC+gvVAs7MNENPiccQKBgQD45gmQR6FP72O+P6usCM7JJcNGO5Afz/m3FU933j09SOh0QDYjjWZ0ZrvieEIrw6FWVVeaib4dNWK/TQYM4oVmg6keYRy20+EbWnwUww6dXdRmuW8ktNuFeEJxH2AsF2ATvq6K/X5AVhUoAI7AHqJuIhe7eQ4Qytnvv6GiNVCy7QKBgQDmSH9eG7JE/3CzR+nyOtsF7PTZlnSdW/r5hi0avh9Ixx66n+V7S8i9qaE0dUUqdZsBhP8SDUqeZSvyYeFFUX82Mz9kp91ioGJkl7jdOzPtvaqN6JtNO/oegF1AUpOgfY8pgyoovpYmzObKvoS4DtgWQY5Sz84t9o5w5UvhzbEQSQKBgHe4FlOK0MGlMQHamFWIawZ/nnzSu5FBtShmHLJYeHZY8k6wcBoLsoM8wxS8qX9petoO9LNFm+dqvVOs1cMu1eGoZJlTNr+ODJHepR5LcGUrM7YxbY9nWsvJO5Qz9kte9vyoVEZQhgCmJ0j1c7RfR9vXlDi9kpFrMQbL0xA1utpFAoGBALAG2tVk9nAnkk54uiufMazl5IQurhVbKg1ysyeuDNvk2WhusUv+MgRIliEzQxuhqksPDqsN3ewWCfHNQBVspoEXy211o5SwZIXgND9n8dnZEXZIR+5R2m9WT/HLLW2QjM5+pMtgZAZkukZgO7M2JZddpR1IG6KmxVsm60o/oQmBAoGAfSiFB1A320sIz1QaibBdEZHf3bTSiey9Bocxmc29VQTZ7opm2D9qoOEMVfTqRPeF5AkuSJLiNTlonYLMJKm7UryRm84HmJJA1crWEKCiqjoZ4e8JVC0nSnhpFUun9z2st5Jhht/bEpQB9J9PazHxmY9JoOhj4bacASthGNcr9eo=";
    const ISSUER: &str = "https://team.cloudflareaccess.com";

    fn b64url(data: &[u8]) -> String {
        use base64::Engine;
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(data)
    }

    fn test_key() -> ring::signature::RsaKeyPair {
        use base64::Engine;
        let der = base64::engine::general_purpose::STANDARD
            .decode(TEST_ONLY_RSA_PKCS8)
            .unwrap();
        ring::signature::RsaKeyPair::from_pkcs8(&der).unwrap()
    }

    /// Access config whose key cache already holds the test key as `kid-1` of `ISSUER`.
    async fn test_cfg(team: Option<&str>) -> CfAccessConfig {
        let cfg = CfAccessConfig::new(
            "contact@josevalerio.com".into(),
            "aud-123".into(),
            team.map(str::to_string),
        );
        let pair = test_key();
        let public: ring::signature::RsaPublicKeyComponents<Vec<u8>> = pair.public().into();
        let key = RsaPublicKey {
            n: public.n,
            e: public.e,
        };
        cfg.keys.issuers.lock().await.insert(
            ISSUER.to_string(),
            IssuerKeys {
                fetched_at: std::time::Instant::now(),
                by_kid: [("kid-1".to_string(), key)].into_iter().collect(),
            },
        );
        cfg
    }

    fn make_jwt(payload: &serde_json::Value) -> String {
        let mut claims = payload.clone();
        if claims.get("iss").is_none() {
            claims["iss"] = json!(ISSUER);
        }
        let input = format!(
            "{}.{}",
            b64url(br#"{"alg":"RS256","kid":"kid-1"}"#),
            b64url(&serde_json::to_vec(&claims).unwrap())
        );
        let key = test_key();
        let mut sig = vec![0; key.public().modulus_len()];
        key.sign(
            &ring::signature::RSA_PKCS1_SHA256,
            &ring::rand::SystemRandom::new(),
            input.as_bytes(),
            &mut sig,
        )
        .unwrap();
        format!("{input}.{}", b64url(&sig))
    }

    #[tokio::test]
    async fn cf_access_rejects_forged_signatures_and_foreign_issuers() {
        let cfg = test_cfg(None).await;
        let now = 1_800_000_000;
        let claims = json!({
            "email": "contact@josevalerio.com",
            "aud": ["aud-123"],
            "exp": now + 600
        });
        let with = |jwt: &str| {
            let mut h = HeaderMap::new();
            h.insert(
                "cf-access-jwt-assertion",
                HeaderValue::from_str(jwt).unwrap(),
            );
            h
        };
        let good = make_jwt(&claims);
        assert!(check_cf_access_headers(&with(&good), &cfg, now).await);

        // Same claims with a made-up signature, or with the claims swapped after signing.
        let (signed, _) = good.rsplit_once('.').unwrap();
        assert!(!check_cf_access_headers(&with(&format!("{signed}.ZmFrZXNpZw")), &cfg, now).await);
        let other = make_jwt(&json!({
            "email": "attacker@example.com",
            "aud": ["aud-123"],
            "exp": now + 600
        }));
        let forged = format!(
            "{}.{}.{}",
            good.split('.').next().unwrap(),
            other.split('.').nth(1).unwrap(),
            good.rsplit('.').next().unwrap()
        );
        assert!(!check_cf_access_headers(&with(&forged), &cfg, now).await);

        // Issuers outside Cloudflare Access, or another team when one is pinned.
        assert_eq!(access_issuer("https://evil.example.com", None), None);
        assert_eq!(
            access_issuer(
                "https://other.cloudflareaccess.com",
                Some("team.cloudflareaccess.com")
            ),
            None
        );
        assert_eq!(
            access_issuer(
                "https://Team.cloudflareaccess.com/",
                Some("team.cloudflareaccess.com")
            ),
            Some(ISSUER.to_string())
        );
        let pinned = test_cfg(Some("other.cloudflareaccess.com")).await;
        assert!(!check_cf_access_headers(&with(&good), &pinned, now).await);
    }

    #[test]
    fn raw_admin_api_without_a_token_answers_loopback_only() {
        let mut hdrs = HeaderMap::new();
        hdrs.insert("authorization", HeaderValue::from_static("Bearer "));
        let vpc_peer = Some("10.20.0.245".parse().unwrap());
        let mapped_loopback = Some("::ffff:127.0.0.1".parse().unwrap());
        // An empty token counts as unset, so "Bearer " never matches it.
        assert_eq!(
            check_auth(vpc_peer, &hdrs, &Some(String::new())),
            Err(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(check_auth(mapped_loopback, &hdrs, &None), Ok(()));
        assert_eq!(
            check_auth(mapped_loopback, &hdrs, &Some("t".into())),
            Err(StatusCode::UNAUTHORIZED)
        );
    }

    #[tokio::test]
    async fn cf_access_checks_email_aud_and_expiry() {
        let cfg = test_cfg(None).await;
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
        assert!(check_cf_access_headers(&hdrs, &cfg, now).await);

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
        assert!(!check_cf_access_headers(&hdrs, &cfg, now).await);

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
        assert!(!check_cf_access_headers(&hdrs, &cfg, now).await);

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
        assert!(!check_cf_access_headers(&hdrs, &cfg, now).await);
    }

    #[tokio::test]
    async fn ui_auth_restricts_cf_access_to_loopback_peers() {
        let cfg = Some(test_cfg(None).await);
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
            )
            .await,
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
            )
            .await,
            Err(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(
            authorize_ui_request(
                Some("10.88.0.5".parse().unwrap()),
                &cf_hdrs,
                &token,
                &cfg,
                now
            )
            .await,
            Err(StatusCode::UNAUTHORIZED)
        );
        assert_eq!(
            authorize_ui_request(None, &cf_hdrs, &token, &cfg, now).await,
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
            )
            .await,
            Ok(())
        );
        assert_eq!(
            authorize_ui_request(
                Some("10.20.1.11".parse().unwrap()),
                &cookie_hdrs,
                &token,
                &cfg,
                now
            )
            .await,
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
            )
            .await,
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
