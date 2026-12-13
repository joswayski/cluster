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

/// Selects a blue/green slot for previews; honored only with a valid preview token.
pub const SLOT_HEADER: &str = "x-cluster-slot";
/// Shared secret that authorizes `X-Cluster-Slot`; never forwarded upstream.
pub const PREVIEW_TOKEN_HEADER: &str = "x-cluster-preview-token";

pub struct RequestCtx {
    started_at: Instant,
    /// `(service, route_key)` of the matched route, set before backend selection so
    /// requests that fail selection (503) are still counted.
    route: Option<(Arc<str>, Arc<str>)>,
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
    /// When set, `X-Cluster-Slot` is honored only on requests carrying
    /// `X-Cluster-Preview-Token` equal to this value. When `None`, the slot header is ignored.
    pub preview_token: Option<String>,
}

impl ClusterProxy {
    pub fn new(
        local_node_id: impl Into<String>,
        table: Arc<ArcSwap<RoutingTable>>,
        metrics: Arc<RouteMetrics>,
        preview_token: Option<String>,
    ) -> Self {
        Self {
            local_node_id: local_node_id.into(),
            table,
            ejection: Arc::new(EjectionTracker::new(3, Duration::from_secs(15))),
            metrics,
            add_served_by_header: true,
            preview_token: preview_token.filter(|t| !t.is_empty()),
        }
    }

    /// The preview slot requested by `X-Cluster-Slot`, if the request is authorized to pick one.
    fn preview_slot(&self, headers: &http::HeaderMap) -> Option<Slot> {
        let token = self.preview_token.as_deref()?;
        let presented = headers.get(PREVIEW_TOKEN_HEADER)?;
        if !constant_time_eq(presented.as_bytes(), token.as_bytes()) {
            return None;
        }
        let slot = headers.get(SLOT_HEADER)?.to_str().ok()?.trim();
        if slot.eq_ignore_ascii_case(Slot::Blue.as_str()) {
            Some(Slot::Blue)
        } else if slot.eq_ignore_ascii_case(Slot::Green.as_str()) {
            Some(Slot::Green)
        } else {
            None
        }
    }
}

/// Compares secrets without short-circuiting on the first differing byte.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let diff = a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y));
    std::hint::black_box(diff) == 0
}

#[async_trait]
impl ProxyHttp for ClusterProxy {
    type CTX = RequestCtx;

    fn new_ctx(&self) -> Self::CTX {
        RequestCtx {
            started_at: Instant::now(),
            route: None,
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

        let slot_override = self.preview_slot(&req.headers);

        let table = self.table.load();
        let no_upstream = || {
            let mut err = Error::new(ErrorType::HTTPStatus(503));
            err.set_context(format!("no healthy upstream for {host}{path}"));
            err
        };
        let route = table.match_route(host, path).ok_or_else(no_upstream)?;
        ctx.route = Some((route.service_name.clone(), route.route_key.clone()));
        // A retry must not report the previous attempt's backend if selection now fails.
        ctx.selected = None;
        let selected = table
            .select_for_route(route, slot_override, &self.ejection, &ctx.tried_instances)
            .ok_or_else(no_upstream)?;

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

    async fn upstream_request_filter(
        &self,
        _session: &mut Session,
        upstream_request: &mut RequestHeader,
        ctx: &mut Self::CTX,
    ) -> Result<()> {
        upstream_request.remove_header(PREVIEW_TOKEN_HEADER);
        if let Some(sel) = &ctx.selected
            && !sel.preserve_host
        {
            upstream_request.insert_header(http::header::HOST, sel.endpoint.addr.to_string())?;
        }
        Ok(())
    }

    fn fail_to_connect(
        &self,
        _session: &mut Session,
        _peer: &HttpPeer,
        ctx: &mut Self::CTX,
        mut e: Box<Error>,
    ) -> Box<Error> {
        if let Some(sel) = &ctx.selected {
            self.ejection.record_failure(&sel.endpoint.instance_id);
        }
        // The connection never opened, so the upstream saw no part of the request: retrying
        // on another backend is safe for every method, including a POST that hit a container
        // replaced mid-rollout.
        if ctx.retries < 2 {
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

    async fn logging(&self, session: &mut Session, e: Option<&Error>, ctx: &mut Self::CTX) {
        let Some((service, route_key)) = &ctx.route else {
            return;
        };
        let status = match session.response_written() {
            Some(r) => r.status.as_u16(),
            // The client went away before a response was written: not a server error.
            None if e.is_some_and(|e| *e.esource() == ErrorSource::Downstream) => 499,
            None => 502,
        };
        let latency_ms = ctx.started_at.elapsed().as_millis() as u64;
        let instance_id = ctx
            .selected
            .as_ref()
            .map_or("", |sel| sel.endpoint.instance_id.as_str());
        self.metrics.record(
            &self.local_node_id,
            service,
            route_key,
            instance_id,
            status,
            latency_ms,
        );
    }
}

/// Runs Pingora on the current thread (call from a dedicated `std::thread::spawn`).
///
/// `preview_token` enables `X-Cluster-Slot` previews for requests that also send
/// `X-Cluster-Preview-Token: <token>`; `None` (or an empty token) disables previews.
pub fn run_pingora_forever(
    bind_addrs: Vec<String>,
    local_node_id: String,
    table: Arc<ArcSwap<RoutingTable>>,
    metrics: Arc<RouteMetrics>,
    preview_token: Option<String>,
) -> anyhow::Result<()> {
    let mut server = Server::new(None)?;
    server.bootstrap();

    let proxy = ClusterProxy::new(local_node_id, table, metrics, preview_token);
    let mut svc = http_proxy_service(&server.configuration, proxy);
    for addr in bind_addrs {
        svc.add_tcp(&addr);
    }
    server.add_service(svc);
    server.run_forever();
}

#[cfg(test)]
mod tests {
    use super::*;

    fn proxy(token: Option<&str>) -> ClusterProxy {
        ClusterProxy::new(
            "node-1",
            Arc::new(ArcSwap::from_pointee(RoutingTable::empty("node-1"))),
            RouteMetrics::new(),
            token.map(str::to_string),
        )
    }

    fn headers(pairs: &[(&'static str, &'static str)]) -> http::HeaderMap {
        let mut map = http::HeaderMap::new();
        for (k, v) in pairs {
            map.insert(*k, http::HeaderValue::from_static(v));
        }
        map
    }

    #[test]
    fn slot_header_requires_matching_preview_token() {
        let with_token = proxy(Some("s3cret"));
        assert_eq!(
            with_token.preview_slot(&headers(&[
                (SLOT_HEADER, "GREEN"),
                (PREVIEW_TOKEN_HEADER, "s3cret")
            ])),
            Some(Slot::Green)
        );
        assert_eq!(
            with_token.preview_slot(&headers(&[
                (SLOT_HEADER, " Blue "),
                (PREVIEW_TOKEN_HEADER, "s3cret")
            ])),
            Some(Slot::Blue)
        );
        assert_eq!(
            with_token.preview_slot(&headers(&[(SLOT_HEADER, "green")])),
            None
        );
        assert_eq!(
            with_token.preview_slot(&headers(&[
                (SLOT_HEADER, "green"),
                (PREVIEW_TOKEN_HEADER, "s3cre")
            ])),
            None
        );
        assert_eq!(
            with_token.preview_slot(&headers(&[
                (SLOT_HEADER, "purple"),
                (PREVIEW_TOKEN_HEADER, "s3cret")
            ])),
            None
        );

        for disabled in [proxy(None), proxy(Some(""))] {
            assert_eq!(
                disabled.preview_slot(&headers(&[
                    (SLOT_HEADER, "green"),
                    (PREVIEW_TOKEN_HEADER, "")
                ])),
                None
            );
        }
    }
}
