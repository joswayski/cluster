use cluster_core::{ClusterSnapshot, InstanceStatus, MatchType, NodeStatus, Slot};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct BackendEndpoint {
    pub instance_id: String,
    pub node_id: String,
    pub slot: Slot,
    pub addr: SocketAddr,
    pub is_local: bool,
}

#[derive(Debug, Clone)]
pub struct CompiledRoute {
    pub host: String,
    pub path: String,
    pub match_type: MatchType,
    pub service_name: String,
    pub blue_weight: u16,
    pub green_weight: u16,
    pub preserve_host: bool,
}

#[derive(Debug)]
pub struct RoutingTable {
    pub revision: i64,
    pub local_node_id: String,
    routes_by_host: HashMap<String, Vec<CompiledRoute>>,
    backends: HashMap<(String, Slot), Vec<BackendEndpoint>>,
    rr_counter: AtomicU64,
    weight_counter: AtomicU64,
}

#[derive(Debug, Clone)]
pub struct SelectedRoute {
    pub service_name: String,
    pub route_key: String,
    pub preserve_host: bool,
    pub endpoint: BackendEndpoint,
}

impl RoutingTable {
    pub fn empty(local_node_id: impl Into<String>) -> Self {
        Self {
            revision: 0,
            local_node_id: local_node_id.into(),
            routes_by_host: HashMap::new(),
            backends: HashMap::new(),
            rr_counter: AtomicU64::new(0),
            weight_counter: AtomicU64::new(0),
        }
    }

    pub fn from_snapshot(snapshot: &ClusterSnapshot, local_node_id: &str) -> Self {
        let node_ip: HashMap<&str, &str> = snapshot
            .nodes
            .iter()
            .filter(|n| n.status != NodeStatus::Offline)
            .map(|n| (n.id.as_str(), n.vpc_ip.as_str()))
            .collect();

        let mut backends: HashMap<(String, Slot), Vec<BackendEndpoint>> = HashMap::new();
        for inst in &snapshot.instances {
            // Critically: ONLY `Healthy` instances receive new traffic.
            // `Draining`, `Starting`, `Stopped`, and `Failed` are strictly excluded,
            // eliminating Kubernetes' drain-vs-SIGTERM 502 race.
            if inst.status != InstanceStatus::Healthy {
                continue;
            }
            let Some(port) = inst.host_port else {
                continue;
            };
            let Some(&ip_str) = node_ip.get(inst.node_id.as_str()) else {
                continue;
            };
            let Ok(ip) = ip_str.parse::<std::net::IpAddr>() else {
                continue;
            };
            let Ok(port_u16) = u16::try_from(port) else {
                continue;
            };
            backends
                .entry((inst.service_name.clone(), inst.slot))
                .or_default()
                .push(BackendEndpoint {
                    instance_id: inst.id.clone(),
                    node_id: inst.node_id.clone(),
                    slot: inst.slot,
                    addr: SocketAddr::new(ip, port_u16),
                    is_local: inst.node_id == local_node_id,
                });
        }

        // Deterministic order for tests and predictable round-robin.
        for list in backends.values_mut() {
            list.sort_by(|a, b| a.instance_id.cmp(&b.instance_id));
        }

        let mut routes_by_host: HashMap<String, Vec<CompiledRoute>> = HashMap::new();
        for r in &snapshot.routes {
            let host = normalize_host(&r.host);
            routes_by_host
                .entry(host.clone())
                .or_default()
                .push(CompiledRoute {
                    host,
                    path: r.path.clone(),
                    match_type: r.match_type,
                    service_name: r.service_name.clone(),
                    blue_weight: r.blue_weight.max(0) as u16,
                    green_weight: r.green_weight.max(0) as u16,
                    preserve_host: r.preserve_host,
                });
        }

        // Auto-register internal service-name routes (`<name>` and `<name>.cluster.internal`)
        // so any container/worker resolves any HTTP service via `/etc/hosts` -> local Pingora
        // with zero CoreDNS overhead.
        for svc in &snapshot.services {
            if svc.container_port.is_none() {
                continue;
            }
            let short_host = normalize_host(&svc.name);
            let fqdn_host = format!("{short_host}.cluster.internal");
            let (blue_weight, green_weight) = match svc.active_slot {
                Slot::Blue => (100, 0),
                Slot::Green => (0, 100),
            };
            for host in [short_host, fqdn_host] {
                routes_by_host.entry(host.clone()).or_insert_with(|| {
                    vec![CompiledRoute {
                        host,
                        path: "/".to_string(),
                        match_type: MatchType::Prefix,
                        service_name: svc.name.clone(),
                        blue_weight,
                        green_weight,
                        preserve_host: true,
                    }]
                });
            }
        }

        // Sort each host's routes so Exact matches come first, then longest Prefix.
        for routes in routes_by_host.values_mut() {
            routes.sort_by(|a, b| {
                let rank_a = match a.match_type {
                    MatchType::Exact => 0,
                    MatchType::Prefix => 1,
                };
                let rank_b = match b.match_type {
                    MatchType::Exact => 0,
                    MatchType::Prefix => 1,
                };
                rank_a
                    .cmp(&rank_b)
                    .then_with(|| b.path.len().cmp(&a.path.len()))
            });
        }

        Self {
            revision: snapshot.revision,
            local_node_id: local_node_id.to_string(),
            routes_by_host,
            backends,
            rr_counter: AtomicU64::new(0),
            weight_counter: AtomicU64::new(0),
        }
    }

    pub fn match_route(&self, host_header: &str, path: &str) -> Option<&CompiledRoute> {
        let host = normalize_host(host_header);
        let candidates = self
            .routes_by_host
            .get(&host)
            .or_else(|| self.routes_by_host.get("*"))?;

        for route in candidates {
            match route.match_type {
                MatchType::Exact => {
                    if path == route.path {
                        return Some(route);
                    }
                }
                MatchType::Prefix => {
                    // `/api` matches `/api` and `/api/...` but not `/apix`.
                    let prefix = route.path.trim_end_matches('/');
                    if prefix.is_empty()
                        || path == route.path
                        || path
                            .strip_prefix(prefix)
                            .is_some_and(|rest| rest.starts_with('/'))
                    {
                        return Some(route);
                    }
                }
            }
        }
        None
    }

    /// Selects a healthy backend endpoint for `(host, path)`, preferring local-node
    /// instances to avoid cross-AZ latency, respecting `X-Cluster-Slot` preview headers,
    /// weighted blue/green splitting, passive ejections, and retry exclusions.
    pub fn select_backend(
        &self,
        host_header: &str,
        path: &str,
        slot_override: Option<Slot>,
        ejected: &EjectionTracker,
        excluded_instances: &HashSet<String>,
    ) -> Option<SelectedRoute> {
        let route = self.match_route(host_header, path)?;
        let desired_slot = slot_override.unwrap_or_else(|| self.pick_slot(route));

        let endpoint = self
            .pick_endpoint(
                &route.service_name,
                desired_slot,
                ejected,
                excluded_instances,
            )
            .or_else(|| {
                // If an explicit `X-Cluster-Slot` header named a slot with zero healthy
                // endpoints (e.g. an external client sending `X-Cluster-Slot: green` on a
                // blue-only service), fall back to the active weighted slot instead of 503.
                if slot_override.is_some() {
                    let active_slot = self.pick_slot(route);
                    return self.pick_endpoint(
                        &route.service_name,
                        active_slot,
                        ejected,
                        excluded_instances,
                    );
                }
                let alt = desired_slot.other();
                let alt_weight = match alt {
                    Slot::Blue => route.blue_weight,
                    Slot::Green => route.green_weight,
                };
                if alt_weight > 0 {
                    self.pick_endpoint(&route.service_name, alt, ejected, excluded_instances)
                } else {
                    None
                }
            })?;

        Some(SelectedRoute {
            service_name: route.service_name.clone(),
            route_key: format!("{}{}", route.host, route.path),
            preserve_host: route.preserve_host,
            endpoint,
        })
    }

    fn pick_slot(&self, route: &CompiledRoute) -> Slot {
        let total = u64::from(route.blue_weight) + u64::from(route.green_weight);
        if total == 0 || route.green_weight == 0 {
            return Slot::Blue;
        }
        if route.blue_weight == 0 {
            return Slot::Green;
        }
        let n = self.weight_counter.fetch_add(1, Ordering::Relaxed) % total;
        if n < u64::from(route.blue_weight) {
            Slot::Blue
        } else {
            Slot::Green
        }
    }

    fn pick_endpoint(
        &self,
        service_name: &str,
        slot: Slot,
        ejected: &EjectionTracker,
        excluded: &HashSet<String>,
    ) -> Option<BackendEndpoint> {
        let all = self.backends.get(&(service_name.to_string(), slot))?;
        let eligible: Vec<&BackendEndpoint> = all
            .iter()
            .filter(|b| !excluded.contains(&b.instance_id) && !ejected.is_ejected(&b.instance_id))
            .collect();

        if eligible.is_empty() {
            // If every endpoint is passively ejected, allow retry against non-excluded endpoints
            // rather than blackholing all traffic.
            let fallback: Vec<&BackendEndpoint> = all
                .iter()
                .filter(|b| !excluded.contains(&b.instance_id))
                .collect();
            if fallback.is_empty() {
                return None;
            }
            let idx = (self.rr_counter.fetch_add(1, Ordering::Relaxed) as usize) % fallback.len();
            return Some(fallback[idx].clone());
        }

        // Local-first preference: keep traffic on the same EC2 when a healthy local instance exists.
        let local: Vec<&BackendEndpoint> =
            eligible.iter().copied().filter(|b| b.is_local).collect();
        let pool = if !local.is_empty() { local } else { eligible };
        let idx = (self.rr_counter.fetch_add(1, Ordering::Relaxed) as usize) % pool.len();
        Some(pool[idx].clone())
    }

    pub fn backend_count(&self, service_name: &str, slot: Slot) -> usize {
        self.backends
            .get(&(service_name.to_string(), slot))
            .map(|v| v.len())
            .unwrap_or(0)
    }

    pub fn has_instance(&self, instance_id: &str) -> bool {
        self.backends
            .values()
            .any(|list| list.iter().any(|b| b.instance_id == instance_id))
    }
}

pub fn normalize_host(host: &str) -> String {
    let trimmed = host.trim().trim_end_matches('.').to_ascii_lowercase();
    // `[::1]:8080` keeps its brackets; only a single trailing `:port` is a port.
    if trimmed.starts_with('[') {
        return match trimmed.find(']') {
            Some(end) => trimmed[..=end].to_string(),
            None => trimmed,
        };
    }
    match trimmed.split_once(':') {
        Some((h, _port)) => h.trim_end_matches('.').to_string(),
        None => trimmed,
    }
}

/// Passive circuit breaker / health ejection tracker (Linkerd-style resilience without sidecars).
#[derive(Debug)]
pub struct EjectionTracker {
    threshold: u32,
    cooldown: Duration,
    entries: Mutex<HashMap<String, EjectionEntry>>,
}

#[derive(Debug, Clone)]
struct EjectionEntry {
    consecutive_failures: u32,
    ejected_until: Option<Instant>,
}

impl EjectionTracker {
    pub fn new(threshold: u32, cooldown: Duration) -> Self {
        Self {
            threshold: threshold.max(1),
            cooldown,
            entries: Mutex::new(HashMap::new()),
        }
    }

    pub fn record_failure(&self, instance_id: &str) {
        let mut map = self.entries.lock().unwrap();
        // Instances that failed a few times and then disappeared (drained, crashed) never
        // record a success, so prune expired entries before the map can grow unbounded.
        if map.len() >= 1024 {
            let now = Instant::now();
            map.retain(|_, e| e.ejected_until.is_some_and(|until| until > now));
        }
        let entry = map.entry(instance_id.to_string()).or_insert(EjectionEntry {
            consecutive_failures: 0,
            ejected_until: None,
        });
        entry.consecutive_failures += 1;
        if entry.consecutive_failures >= self.threshold {
            entry.ejected_until = Some(Instant::now() + self.cooldown);
        }
    }

    pub fn record_success(&self, instance_id: &str) {
        let mut map = self.entries.lock().unwrap();
        if !map.is_empty() {
            map.remove(instance_id);
        }
    }

    pub fn is_ejected(&self, instance_id: &str) -> bool {
        let mut map = self.entries.lock().unwrap();
        let Some(entry) = map.get(instance_id) else {
            return false;
        };
        if let Some(until) = entry.ejected_until {
            if Instant::now() < until {
                return true;
            }
            map.remove(instance_id);
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use cluster_core::{Instance, Node, Route};

    fn sample_snapshot() -> ClusterSnapshot {
        let now = Utc::now();
        ClusterSnapshot {
            revision: 5,
            captured_at: now,
            nodes: vec![
                Node {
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
                },
                Node {
                    id: "node-2".into(),
                    vpc_ip: "127.0.0.2".into(),
                    tailscale_ip: None,
                    admin_port: 9443,
                    az: "us-east-1b".into(),
                    status: NodeStatus::Ready,
                    cpu_millicores: 2000,
                    memory_mb: 4096,
                    agent_version: "0.1.0".into(),
                    last_heartbeat_at: now,
                },
            ],
            services: vec![cluster_core::Service {
                name: "caper-api".into(),
                image: "caper:api".into(),
                replicas: 2,
                strategy: cluster_core::DeployStrategy::Rolling,
                active_slot: Slot::Blue,
                container_port: Some(3001),
                health_path: Some("/healthz".into()),
                drain_seconds: 15,
                deploy_timeout_seconds: 120,
                spread_across_nodes: true,
                cpu_weight: 100,
                memory_mb: 512,
                scratch_mb: None,
                iam_role_arn: None,
                depends_on: vec![],
                command: vec![],
                env: std::collections::BTreeMap::new(),
                secret_refs: vec![],
                secrets_digest: String::new(),
                config_hash: "cfg".into(),
                desired_generation: 1,
                previous_image: None,
                updated_at: now,
            }],
            instances: vec![
                Instance {
                    id: "gw-1".into(),
                    service_name: "caper-gateway".into(),
                    node_id: "node-1".into(),
                    slot: Slot::Blue,
                    generation: 1,
                    image: "caper:api".into(),
                    config_hash: "a".into(),
                    secrets_digest: "".into(),
                    host_port: Some(30001),
                    container_id: Some("c1".into()),
                    status: InstanceStatus::Healthy,
                    exit_reason: None,
                    exit_code: None,
                    log_tail: None,
                    drain_started_at: None,
                    started_at: now,
                    updated_at: now,
                },
                Instance {
                    id: "api-local".into(),
                    service_name: "caper-api".into(),
                    node_id: "node-1".into(),
                    slot: Slot::Blue,
                    generation: 1,
                    image: "caper:api".into(),
                    config_hash: "a".into(),
                    secrets_digest: "".into(),
                    host_port: Some(30002),
                    container_id: Some("c2".into()),
                    status: InstanceStatus::Healthy,
                    exit_reason: None,
                    exit_code: None,
                    log_tail: None,
                    drain_started_at: None,
                    started_at: now,
                    updated_at: now,
                },
                Instance {
                    id: "api-draining".into(),
                    service_name: "caper-api".into(),
                    node_id: "node-1".into(),
                    slot: Slot::Blue,
                    generation: 0,
                    image: "caper:old".into(),
                    config_hash: "old".into(),
                    secrets_digest: "".into(),
                    host_port: Some(30099),
                    container_id: Some("c99".into()),
                    status: InstanceStatus::Draining,
                    exit_reason: None,
                    exit_code: None,
                    log_tail: None,
                    drain_started_at: Some(now),
                    started_at: now,
                    updated_at: now,
                },
                Instance {
                    id: "api-green".into(),
                    service_name: "caper-api".into(),
                    node_id: "node-2".into(),
                    slot: Slot::Green,
                    generation: 2,
                    image: "caper:v2".into(),
                    config_hash: "b".into(),
                    secrets_digest: "".into(),
                    host_port: Some(30003),
                    container_id: Some("c3".into()),
                    status: InstanceStatus::Healthy,
                    exit_reason: None,
                    exit_code: None,
                    log_tail: None,
                    drain_started_at: None,
                    started_at: now,
                    updated_at: now,
                },
                Instance {
                    id: "web-1".into(),
                    service_name: "caper-web".into(),
                    node_id: "node-2".into(),
                    slot: Slot::Blue,
                    generation: 1,
                    image: "caper:web".into(),
                    config_hash: "w".into(),
                    secrets_digest: "".into(),
                    host_port: Some(30004),
                    container_id: Some("c4".into()),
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
                    path: "/".into(),
                    match_type: MatchType::Prefix,
                    service_name: "caper-web".into(),
                    blue_weight: 100,
                    green_weight: 0,
                    preserve_host: true,
                },
                Route {
                    id: 2,
                    host: "caper.chat".into(),
                    path: "/api".into(),
                    match_type: MatchType::Prefix,
                    service_name: "caper-api".into(),
                    blue_weight: 100,
                    green_weight: 0,
                    preserve_host: true,
                },
                Route {
                    id: 3,
                    host: "caper.chat".into(),
                    path: "/api/chat/events".into(),
                    match_type: MatchType::Exact,
                    service_name: "caper-gateway".into(),
                    blue_weight: 100,
                    green_weight: 0,
                    preserve_host: true,
                },
            ],
        }
    }

    #[test]
    fn exact_beats_prefix_excludes_draining_and_supports_preview_slot() {
        let table = RoutingTable::from_snapshot(&sample_snapshot(), "node-1");
        let ej = EjectionTracker::new(2, Duration::from_secs(10));
        let empty = HashSet::new();

        // Exact /api/chat/events routes to caper-gateway
        let gw = table
            .select_backend("caper.chat", "/api/chat/events", None, &ej, &empty)
            .unwrap();
        assert_eq!(gw.service_name, "caper-gateway");
        assert_eq!(gw.endpoint.instance_id, "gw-1");

        // /api/healthz routes to caper-api and never selects draining instance
        for _ in 0..10 {
            let api = table
                .select_backend("caper.chat:443", "/api/healthz", None, &ej, &empty)
                .unwrap();
            assert_eq!(api.service_name, "caper-api");
            assert_eq!(api.endpoint.instance_id, "api-local");
        }

        // X-Cluster-Slot: green previews green slot before cutover
        let preview = table
            .select_backend("caper.chat", "/api/healthz", Some(Slot::Green), &ej, &empty)
            .unwrap();
        assert_eq!(preview.endpoint.instance_id, "api-green");

        // / routes to caper-web on peer node-2
        let web = table
            .select_backend("caper.chat", "/login", None, &ej, &empty)
            .unwrap();
        assert_eq!(web.service_name, "caper-web");
        assert_eq!(web.endpoint.instance_id, "web-1");

        // Auto-register internal service-name routes (`<svc>` and `<svc>.cluster.internal`)
        let internal = table
            .select_backend("caper-api:8080", "/healthz", None, &ej, &empty)
            .unwrap();
        assert_eq!(internal.service_name, "caper-api");
        assert_eq!(internal.endpoint.instance_id, "api-local");

        let fqdn = table
            .select_backend(
                "caper-api.cluster.internal:8080",
                "/healthz",
                None,
                &ej,
                &empty,
            )
            .unwrap();
        assert_eq!(fqdn.service_name, "caper-api");
        assert_eq!(fqdn.endpoint.instance_id, "api-local");

        // Prefix `/api` must not capture `/apix`, which falls through to `/`.
        let not_api = table
            .select_backend("caper.chat", "/apix", None, &ej, &empty)
            .unwrap();
        assert_eq!(not_api.service_name, "caper-web");
        let api_root = table
            .select_backend("caper.chat.", "/api", None, &ej, &empty)
            .unwrap();
        assert_eq!(api_root.service_name, "caper-api");

        // Spoofed X-Cluster-Slot: green on a blue-only service falls back to blue instead of 503
        let fallback = table
            .select_backend("caper.chat", "/login", Some(Slot::Green), &ej, &empty)
            .unwrap();
        assert_eq!(fallback.service_name, "caper-web");
        assert_eq!(fallback.endpoint.instance_id, "web-1");
    }
}
