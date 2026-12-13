use crate::metrics::RouteMetrics;
use crate::routing::{EjectionTracker, RoutingTable, SelectedRoute};
use arc_swap::ArcSwap;
use async_trait::async_trait;
use cluster_core::Slot;
use pingora::prelude::*;
use pingora::proxy::{ProxyHttp, Session};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub struct RequestCtx {
    started_at: Instant,
    selected: Option<SelectedRoute>,
    tried_instances: HashSet<String>,
    retries: u8,
}

pub struct ClusterProxy {
    pub local_node_id: String,
    pub table: Arc<ArcSwap<RoutingTable>>,
    pub ejection: Arc<EjectionTracker>,
    pub metrics: Arc<RouteMetrics>,
    pub add_served_by_header: bool,
}

impl ClusterProxy {
    pub fn new(
        local_node_id: impl Into<String>,
        table: Arc<ArcSwap<RoutingTable>>,
        metrics: Arc<RouteMetrics>,
    ) -> Self {
        Self {
            local_node_id: local_node_id.into(),
            table,
            ejection: Arc::new(EjectionTracker::new(3, Duration::from_secs(15))),
            metrics,
            add_served_by_header: true,
        }
    }
}

#[async_trait]
impl ProxyHttp for ClusterProxy {
    type CTX = RequestCtx;

    fn new_ctx(&self) -> Self::CTX {
        RequestCtx {
            started_at: Instant::now(),
            selected: None,
            tried_instances: HashSet::new(),
            retries: 0,
        }
    }

    async fn upstream_peer(
        &self,
        session: &mut Session,
        ctx: &mut Self::CTX,
    ) -> Result<Box<HttpPeer>> {
        let req = session.req_header();
        let host = req
            .headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .or_else(|| req.uri.host())
            .unwrap_or("*");
        let path = req.uri.path();

        let slot_override = req
            .headers
            .get("x-cluster-slot")
            .and_then(|v| v.to_str().ok())
            .and_then(Slot::parse);

        let table = self.table.load();
        let selected = table
            .select_backend(
                host,
                path,
                slot_override,
                &self.ejection,
                &ctx.tried_instances,
            )
            .ok_or_else(|| {
                let mut err = Error::new(ErrorType::HTTPStatus(503));
                err.set_context(format!("no healthy upstream for {host}{path}"));
                err
            })?;

        ctx.tried_instances
            .insert(selected.endpoint.instance_id.clone());
        let addr = selected.endpoint.addr;
        ctx.selected = Some(selected);

        // Plain HTTP over loopback / VPC / WireGuard (no BoringSSL/OpenSSL C build needed).
        let is_upgrade = req.headers.get("upgrade").is_some();
        let is_sse = req
            .headers
            .get("accept")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("text/event-stream"));
        let mut peer = HttpPeer::new(addr, false, String::new());
        peer.options.connection_timeout = Some(Duration::from_secs(3));
        peer.options.read_timeout = if is_upgrade || is_sse {
            None
        } else {
            Some(Duration::from_secs(300))
        };
        peer.options.write_timeout = Some(Duration::from_secs(60));
        Ok(Box::new(peer))
    }

    fn fail_to_connect(
        &self,
        session: &mut Session,
        _peer: &HttpPeer,
        ctx: &mut Self::CTX,
        mut e: Box<Error>,
    ) -> Box<Error> {
        if let Some(sel) = &ctx.selected {
            self.ejection.record_failure(&sel.endpoint.instance_id);
        }
        // Automatically retry idempotent methods on another healthy backend.
        let method = &session.req_header().method;
        let idempotent = matches!(method.as_str(), "GET" | "HEAD" | "OPTIONS");
        if idempotent && ctx.retries < 2 {
            ctx.retries += 1;
            e.set_retry(true);
        }
        e
    }

    async fn response_filter(
        &self,
        _session: &mut Session,
        upstream_response: &mut pingora::http::ResponseHeader,
        ctx: &mut Self::CTX,
    ) -> Result<()> {
        if let Some(sel) = &ctx.selected {
            self.ejection.record_success(&sel.endpoint.instance_id);
            if self.add_served_by_header {
                let value = format!("{}/{}", sel.endpoint.node_id, sel.endpoint.instance_id);
                let _ = upstream_response.insert_header("x-served-by", value);
            }
        }
        Ok(())
    }

    async fn logging(&self, session: &mut Session, _e: Option<&Error>, ctx: &mut Self::CTX) {
        let status = session
            .response_written()
            .map(|r| r.status.as_u16())
            .unwrap_or(502);
        let latency_ms = ctx.started_at.elapsed().as_millis() as u64;
        if let Some(sel) = &ctx.selected {
            self.metrics.record(
                &self.local_node_id,
                &sel.service_name,
                &sel.route_key,
                &sel.endpoint.instance_id,
                status,
                latency_ms,
            );
        }
    }
}

/// Runs Pingora on the current thread (call from a dedicated `std::thread::spawn`).
pub fn run_pingora_forever(
    bind_addrs: Vec<String>,
    local_node_id: String,
    table: Arc<ArcSwap<RoutingTable>>,
    metrics: Arc<RouteMetrics>,
) -> anyhow::Result<()> {
    let mut server = Server::new(None)?;
    server.bootstrap();

    let proxy = ClusterProxy::new(local_node_id, table, metrics);
    let mut svc = http_proxy_service(&server.configuration, proxy);
    for addr in bind_addrs {
        svc.add_tcp(&addr);
    }
    server.add_service(svc);
    server.run_forever();
}
