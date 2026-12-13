use arc_swap::ArcSwap;
use axum::Router;
use axum::extract::ws::{Message, WebSocketUpgrade};
use axum::http::HeaderMap;
use axum::routing::get;
use chrono::Utc;
use cluster_core::{
    ClusterSnapshot, Instance, InstanceStatus, MatchType, Node, NodeStatus, Route, Slot,
};
use cluster_proxy::{ClusterProxy, ProxyServer, RouteMetrics, RoutingTable, run_pingora_forever};
use futures_util::{SinkExt, StreamExt};
use std::net::TcpListener;
use std::sync::Arc;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port()
}

async fn spawn_http_backend(label: &'static str) -> u16 {
    let app = Router::new()
        .route(
            "/api/whoami",
            get(move |headers: HeaderMap| async move {
                let auth = headers
                    .get("authorization")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                let media = headers
                    .get("x-caper-media-token")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                format!("{label}|auth={auth}|media={media}")
            }),
        )
        .route(
            "/api/echo",
            get(move |headers: HeaderMap| async move {
                let header = |name: &str| {
                    headers
                        .get(name)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string()
                };
                format!(
                    "{label}|host={}|preview={}",
                    header("host"),
                    header("x-cluster-preview-token")
                )
            })
            .post(move |body: String| async move { format!("{label}:{body}") }),
        )
        .route(
            "/api/chat/events",
            get(|ws: WebSocketUpgrade| async move {
                ws.on_upgrade(|mut socket| async move {
                    while let Some(Ok(Message::Text(text))) = socket.next().await {
                        let _ = socket
                            .send(Message::Text(format!("gw-echo:{text}").into()))
                            .await;
                    }
                })
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    port
}

fn build_snapshot(
    rev: i64,
    blue_port: u16,
    blue_status: InstanceStatus,
    green_port: u16,
    gw_port: u16,
    blue_weight: i16,
    green_weight: i16,
) -> ClusterSnapshot {
    let now = Utc::now();
    ClusterSnapshot {
        revision: rev,
        captured_at: now,
        nodes: vec![Node {
            id: "node-1".into(),
            vpc_ip: "127.0.0.1".into(),
            tailscale_ip: None,
            admin_port: 9443,
            az: "us-east-1a".into(),
            status: NodeStatus::Ready,
            cpu_millicores: 2000,
            memory_mb: 4096,
            agent_version: "0.1.0".into(),
            last_heartbeat_at: now,
        }],
        services: vec![],
        instances: vec![
            Instance {
                id: "api-blue".into(),
                service_name: "caper-api".into(),
                node_id: "node-1".into(),
                slot: Slot::Blue,
                generation: 1,
                image: "caper:v1".into(),
                config_hash: "h1".into(),
                secrets_digest: "".into(),
                host_port: Some(i32::from(blue_port)),
                container_id: Some("c-blue".into()),
                status: blue_status,
                exit_reason: None,
                exit_code: None,
                log_tail: None,
                drain_started_at: None,
                started_at: now,
                updated_at: now,
            },
            Instance {
                id: "api-green".into(),
                service_name: "caper-api".into(),
                node_id: "node-1".into(),
                slot: Slot::Green,
                generation: 2,
                image: "caper:v2".into(),
                config_hash: "h2".into(),
                secrets_digest: "".into(),
                host_port: Some(i32::from(green_port)),
                container_id: Some("c-green".into()),
                status: InstanceStatus::Healthy,
                exit_reason: None,
                exit_code: None,
                log_tail: None,
                drain_started_at: None,
                started_at: now,
                updated_at: now,
            },
            Instance {
                id: "gw-1".into(),
                service_name: "caper-gateway".into(),
                node_id: "node-1".into(),
                slot: Slot::Blue,
                generation: 1,
                image: "caper:gw".into(),
                config_hash: "hg".into(),
                secrets_digest: "".into(),
                host_port: Some(i32::from(gw_port)),
                container_id: Some("c-gw".into()),
                status: InstanceStatus::Healthy,
                exit_reason: None,
                exit_code: None,
                log_tail: None,
                drain_started_at: None,
                started_at: now,
                updated_at: now,
            },
        ],
        routes: vec![
            Route {
                id: 1,
                host: "caper.chat".into(),
                path: "/api".into(),
                match_type: MatchType::Prefix,
                service_name: "caper-api".into(),
                blue_weight,
                green_weight,
                preserve_host: true,
            },
            Route {
                id: 2,
                host: "caper.chat".into(),
                path: "/api/chat/events".into(),
                match_type: MatchType::Exact,
                service_name: "caper-gateway".into(),
                blue_weight: 100,
                green_weight: 0,
                preserve_host: true,
            },
            // Upstream sees its own address as Host.
            Route {
                id: 3,
                host: "raw.test".into(),
                path: "/".into(),
                match_type: MatchType::Prefix,
                service_name: "caper-api".into(),
                blue_weight,
                green_weight,
                preserve_host: false,
            },
            // Matches, but the service has no healthy instances: 503.
            Route {
                id: 4,
                host: "ghost.test".into(),
                path: "/".into(),
                match_type: MatchType::Prefix,
                service_name: "ghost".into(),
                blue_weight: 100,
                green_weight: 0,
                preserve_host: true,
            },
        ],
    }
}

#[tokio::test]
async fn pingora_routes_headers_websockets_preview_and_atomic_blue_green_flip() {
    let blue_port = spawn_http_backend("blue-v1").await;
    let green_port = spawn_http_backend("green-v2").await;
    let gw_port = spawn_http_backend("gateway").await;
    let proxy_port = free_port();

    let initial = build_snapshot(
        1,
        blue_port,
        InstanceStatus::Healthy,
        green_port,
        gw_port,
        100,
        0,
    );
    let table = Arc::new(ArcSwap::from_pointee(RoutingTable::from_snapshot(
        &initial, "node-1",
    )));
    let metrics = RouteMetrics::new();

    {
        let table = table.clone();
        let metrics = metrics.clone();
        std::thread::spawn(move || {
            let _ = run_pingora_forever(
                vec![format!("127.0.0.1:{proxy_port}")],
                "node-1".into(),
                table,
                metrics,
                Some("preview-secret".into()),
            );
        });
    }

    // Wait for Pingora listener to bind.
    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{proxy_port}/api/whoami");
    let mut ready = false;
    for _ in 0..40 {
        if let Ok(resp) = client
            .get(&url)
            .header("Host", "caper.chat")
            .header("Authorization", "Bearer tok-123")
            .header("X-Caper-Media-Token", "media-xyz")
            .send()
            .await
            && resp.status().is_success()
        {
            assert_eq!(
                resp.headers()
                    .get("x-served-by")
                    .and_then(|v| v.to_str().ok()),
                Some("node-1/api-blue")
            );
            let body = resp.text().await.unwrap();
            assert_eq!(body, "blue-v1|auth=Bearer tok-123|media=media-xyz");
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(ready, "Pingora proxy did not become ready in time");

    // Preview green slot BEFORE cutover: X-Cluster-Slot needs the preview token.
    let echo_url = format!("http://127.0.0.1:{proxy_port}/api/echo");
    let preview = client
        .get(&echo_url)
        .header("Host", "caper.chat")
        .header("X-Cluster-Slot", "GREEN")
        .header("X-Cluster-Preview-Token", "preview-secret")
        .send()
        .await
        .unwrap();
    // Token is stripped before reaching the upstream; Host is preserved.
    assert_eq!(
        preview.text().await.unwrap(),
        "green-v2|host=caper.chat|preview="
    );

    // Without the token (or with a wrong one), the slot header is ignored.
    for token in [None, Some("wrong-secret")] {
        let mut req = client
            .get(&url)
            .header("Host", "caper.chat")
            .header("X-Cluster-Slot", "green");
        if let Some(token) = token {
            req = req.header("X-Cluster-Preview-Token", token);
        }
        let resp = req.send().await.unwrap();
        assert_eq!(resp.text().await.unwrap(), "blue-v1|auth=|media=");
    }

    // preserve_host = false: the upstream sees its own address as Host.
    let raw = client
        .get(&echo_url)
        .header("Host", "raw.test")
        .send()
        .await
        .unwrap();
    assert_eq!(
        raw.text().await.unwrap(),
        format!("blue-v1|host=127.0.0.1:{blue_port}|preview=")
    );

    // A matched route with no healthy upstream is a counted 503.
    let ghost = client
        .get(&url)
        .header("Host", "ghost.test")
        .send()
        .await
        .unwrap();
    assert_eq!(ghost.status(), 503);

    // Exact path /api/chat/events upgrades WebSocket through Pingora to caper-gateway!
    let mut ws_req = format!("ws://127.0.0.1:{proxy_port}/api/chat/events")
        .into_client_request()
        .unwrap();
    ws_req
        .headers_mut()
        .insert("Host", "caper.chat".parse().unwrap());
    let (mut ws, _) = tokio_tungstenite::connect_async(ws_req).await.unwrap();
    ws.send(tokio_tungstenite::tungstenite::Message::Text(
        "hello-caper".into(),
    ))
    .await
    .unwrap();
    let reply = ws.next().await.unwrap().unwrap().into_text().unwrap();
    assert_eq!(reply.as_str(), "gw-echo:hello-caper");
    ws.close(None).await.unwrap();
    drop(ws);

    // Atomic blue-green flip + mark blue Draining via ArcSwap (zero downtime!).
    let flipped = build_snapshot(
        2,
        blue_port,
        InstanceStatus::Draining,
        green_port,
        gw_port,
        0,
        100,
    );
    table.store(Arc::new(RoutingTable::from_snapshot(&flipped, "node-1")));

    for _ in 0..5 {
        let resp = client
            .get(&url)
            .header("Host", "caper.chat")
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(
            resp.headers()
                .get("x-served-by")
                .and_then(|v| v.to_str().ok()),
            Some("node-1/api-green")
        );
        assert_eq!(resp.text().await.unwrap(), "green-v2|auth=|media=");
    }

    // Metrics recorded per route.
    let snap = metrics.snapshot();
    assert!(snap.get("caper.chat/api").map(|s| s.requests).unwrap_or(0) >= 6);
    let ghost = &snap["ghost.test/"];
    assert_eq!((ghost.requests, ghost.status_5xx), (1, 1));

    // The WebSocket session is logged once it ends: a success, not a 5xx.
    let mut ws_stats = None;
    for _ in 0..40 {
        if let Some(s) = metrics.snapshot().get("caper.chat/api/chat/events") {
            ws_stats = Some(s.clone());
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let ws_stats = ws_stats.expect("WebSocket request was not recorded");
    assert_eq!(ws_stats.requests, 1);
    assert_eq!(ws_stats.status_2xx, 1);
    assert_eq!(ws_stats.status_5xx, 0);
    assert_eq!(ws_stats.latency_samples, 0);
}

#[tokio::test]
async fn connect_failures_retry_every_method_on_another_backend() {
    let live_port = spawn_http_backend("live").await;
    // Nothing listens here, like a container that just exited mid-rollout.
    let dead_port = free_port();
    let gw_port = spawn_http_backend("gateway").await;
    let proxy_port = free_port();

    let mut snapshot = build_snapshot(
        1,
        dead_port,
        InstanceStatus::Healthy,
        live_port,
        gw_port,
        100,
        0,
    );
    // Put both caper-api instances in the blue slot so round-robin alternates between them.
    for inst in &mut snapshot.instances {
        inst.slot = Slot::Blue;
    }
    let table = Arc::new(ArcSwap::from_pointee(RoutingTable::from_snapshot(
        &snapshot, "node-1",
    )));
    {
        let table = table.clone();
        let metrics = RouteMetrics::new();
        std::thread::spawn(move || {
            let _ = run_pingora_forever(
                vec![format!("127.0.0.1:{proxy_port}")],
                "node-1".into(),
                table,
                metrics,
                None,
            );
        });
    }

    let client = reqwest::Client::new();
    let url = format!("http://127.0.0.1:{proxy_port}/api/echo");
    let mut ready = false;
    for _ in 0..40 {
        if tokio::net::TcpStream::connect(("127.0.0.1", proxy_port))
            .await
            .is_ok()
        {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(ready, "Pingora proxy did not become ready in time");

    // The upstream never saw a request whose connection failed, so even POST is safe to
    // send to the other backend instead of failing.
    for i in 0..6 {
        let resp = client
            .post(&url)
            .header("Host", "caper.chat")
            .body(format!("req-{i}"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200, "POST #{i}");
        assert_eq!(resp.text().await.unwrap(), format!("live:req-{i}"));
    }
}

#[tokio::test]
async fn serves_on_an_inherited_listening_socket() {
    let blue_port = spawn_http_backend("blue-v1").await;
    let green_port = spawn_http_backend("green-v2").await;
    let gw_port = spawn_http_backend("gateway").await;
    let snapshot = build_snapshot(
        1,
        blue_port,
        InstanceStatus::Healthy,
        green_port,
        gw_port,
        100,
        0,
    );
    // Like a systemd socket: already bound and listening, and in blocking mode.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let bind = listener.local_addr().unwrap().to_string();
    {
        let bind = bind.clone();
        let table = Arc::new(ArcSwap::from_pointee(RoutingTable::from_snapshot(
            &snapshot, "node-1",
        )));
        std::thread::spawn(move || {
            let _ = ProxyServer {
                bind_addrs: vec![bind.clone()],
                inherited: vec![(bind, listener)],
                proxy: ClusterProxy::new("node-1", table, RouteMetrics::new(), None),
            }
            .run_forever();
        });
    }

    // Each request opens a new connection, so the proxy must keep accepting on the
    // inherited socket rather than serve one connection and stall.
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(0)
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap();
    for i in 0..5 {
        let resp = client
            .get(format!("http://{bind}/api/whoami"))
            .header("Host", "caper.chat")
            .send()
            .await
            .unwrap_or_else(|err| panic!("request #{i}: {err}"));
        assert_eq!(resp.status(), 200, "request #{i}");
        assert!(resp.text().await.unwrap().starts_with("blue-v1|"));
    }
}
