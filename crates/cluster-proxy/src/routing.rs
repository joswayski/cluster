use cluster_core::{ClusterSnapshot, InstanceStatus, MatchType, NodeStatus, Slot};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct BackendEndpoint {
    pub instance_id: String,
    pub node_id: String,
    pub slot: Slot,
    pub addr: SocketAddr,
    pub is_local: bool,
}

#[derive(Debug)]
pub struct CompiledRoute {
    pub host: String,
    pub path: String,
    pub match_type: MatchType,
    pub service_name: Arc<str>,
    /// `host + path`, the key used for per-route metrics.
    pub route_key: Arc<str>,
    pub blue_weight: u16,
    pub green_weight: u16,
    pub preserve_host: bool,
    /// Per-route blue/green split counter, so routes never alias each other's split.
    weight_counter: AtomicU64,
}

impl CompiledRoute {
    fn new(
        host: String,
        path: String,
        match_type: MatchType,
        service_name: &str,
        blue_weight: u16,
        green_weight: u16,
        preserve_host: bool,
    ) -> Self {
        Self {
            route_key: Arc::from(format!("{host}{path}")),
            host,
            path,
            match_type,
            service_name: Arc::from(service_name),
            blue_weight,
            green_weight,
            preserve_host,
            weight_counter: AtomicU64::new(random_seed()),
        }
    }
}

/// Starting value for a round-robin or weight counter. Tables are rebuilt on every revision
/// change, so counters starting at 0 would send the first requests after each rebuild to
/// the same backend, and to blue only for the first `blue_weight` requests of a split.
fn random_seed() -> u64 {
    use std::hash::BuildHasher;
    std::collections::hash_map::RandomState::new().hash_one(std::time::Instant::now())
}

/// Endpoints of one `(service, slot)` with their own round-robin counter.
#[derive(Debug)]
struct BackendPool {
    endpoints: Vec<BackendEndpoint>,
    rr_counter: AtomicU64,
}

impl Default for BackendPool {
    fn default() -> Self {
        Self {
            endpoints: Vec::new(),
            rr_counter: AtomicU64::new(random_seed()),
        }
    }
}

#[derive(Debug, Default)]
struct ServiceBackends {
    blue: BackendPool,
    green: BackendPool,
}

impl ServiceBackends {
    fn pool(&self, slot: Slot) -> &BackendPool {
        match slot {
            Slot::Blue => &self.blue,
            Slot::Green => &self.green,
        }
    }

    fn pool_mut(&mut self, slot: Slot) -> &mut BackendPool {
        match slot {
            Slot::Blue => &mut self.blue,
            Slot::Green => &mut self.green,
        }
    }
}

#[derive(Debug)]
pub struct RoutingTable {
    pub revision: i64,
    pub local_node_id: String,
    routes_by_host: HashMap<String, Vec<CompiledRoute>>,
    backends: HashMap<String, ServiceBackends>,
}

#[derive(Debug, Clone)]
pub struct SelectedRoute {
    pub service_name: Arc<str>,
    pub route_key: Arc<str>,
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
        }
    }

    pub fn from_snapshot(snapshot: &ClusterSnapshot, local_node_id: &str) -> Self {
        let node_ip: HashMap<&str, &str> = snapshot
            .nodes
            .iter()
            .filter(|n| n.status != NodeStatus::Offline)
            .map(|n| (n.id.as_str(), n.vpc_ip.as_str()))
            .collect();

        let mut backends: HashMap<String, ServiceBackends> = HashMap::new();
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
                .entry(inst.service_name.clone())
                .or_default()
                .pool_mut(inst.slot)
                .endpoints
                .push(BackendEndpoint {
                    instance_id: inst.id.clone(),
                    node_id: inst.node_id.clone(),
                    slot: inst.slot,
                    addr: SocketAddr::new(ip, port_u16),
                    is_local: inst.node_id == local_node_id,
                });
        }

        // Deterministic order for tests and predictable round-robin.
        for svc in backends.values_mut() {
            for pool in [&mut svc.blue, &mut svc.green] {
                pool.endpoints
                    .sort_by(|a, b| a.instance_id.cmp(&b.instance_id));
            }
        }

        let mut routes_by_host: HashMap<String, Vec<CompiledRoute>> = HashMap::new();
        for r in &snapshot.routes {
            let host = normalize_host(&r.host);
            routes_by_host
                .entry(host.clone())
                .or_default()
                .push(CompiledRoute::new(
                    host,
                    r.path.clone(),
                    r.match_type,
                    &r.service_name,
                    r.blue_weight.max(0) as u16,
                    r.green_weight.max(0) as u16,
                    r.preserve_host,
                ));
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
                    vec![CompiledRoute::new(
                        host,
                        "/".to_string(),
                        MatchType::Prefix,
                        &svc.name,
                        blue_weight,
                        green_weight,
                        true,
                    )]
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
    /// instances to avoid cross-AZ latency, respecting an (already authorized) preview
    /// slot override, weighted blue/green splitting, passive ejections, and retry exclusions.
    pub fn select_backend(
        &self,
        host_header: &str,
        path: &str,
        slot_override: Option<Slot>,
        ejected: &EjectionTracker,
        excluded_instances: &HashSet<String>,
    ) -> Option<SelectedRoute> {
        let route = self.match_route(host_header, path)?;
        self.select_for_route(route, slot_override, ejected, excluded_instances)
    }

    /// Selects a healthy backend endpoint for an already matched `route`.
    pub fn select_for_route(
        &self,
        route: &CompiledRoute,
        slot_override: Option<Slot>,
        ejected: &EjectionTracker,
        excluded_instances: &HashSet<String>,
    ) -> Option<SelectedRoute> {
        let desired_slot = slot_override.unwrap_or_else(|| pick_slot(route));

        let endpoint = self
            .pick_endpoint(
                &route.service_name,
                desired_slot,
                ejected,
                excluded_instances,
            )
            .or_else(|| {
                // If a preview override named a slot with zero healthy endpoints
                // (e.g. `X-Cluster-Slot: green` on a blue-only service), fall back to
                // the active weighted slot instead of 503.
                if slot_override.is_some() {
                    let active_slot = pick_slot(route);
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
            route_key: route.route_key.clone(),
            preserve_host: route.preserve_host,
            endpoint,
        })
    }

    fn pick_endpoint(
        &self,
        service_name: &str,
        slot: Slot,
        ejected: &EjectionTracker,
        excluded: &HashSet<String>,
    ) -> Option<BackendEndpoint> {
        let pool = self.backends.get(service_name)?.pool(slot);
        let all = &pool.endpoints;
        if all.is_empty() {
            return None;
        }
        let turn = pool.rr_counter.fetch_add(1, Ordering::Relaxed) as usize;

        // One lock and no allocation per request: count the candidates, then take the
        // `turn`-th one.
        let mut ejections = ejected.entries.lock().unwrap();
        let now = Instant::now();
        if !ejections.is_empty() {
            // Same as `is_ejected`: expired ejections end their failure streaks.
            for b in all {
                EjectionTracker::expire_in(&mut ejections, &b.instance_id, now);
            }
        }
        let ejections = &*ejections;
        let not_excluded = |b: &&BackendEndpoint| !excluded.contains(&b.instance_id);
        let eligible = |b: &&BackendEndpoint| {
            not_excluded(b) && !EjectionTracker::is_ejected_in(ejections, &b.instance_id, now)
        };
        let nth = |pred: &dyn Fn(&&BackendEndpoint) -> bool| {
            let count = all.iter().filter(pred).count();
            (count > 0).then(|| all.iter().filter(pred).nth(turn % count))?
        };

        // Local-first preference: keep traffic on the same EC2 when a healthy local
        // instance exists, then any eligible instance. If every endpoint is passively
        // ejected, allow non-excluded endpoints rather than blackholing all traffic.
        nth(&|b| b.is_local && eligible(b))
            .or_else(|| nth(&eligible))
            .or_else(|| nth(&not_excluded))
            .cloned()
    }

    pub fn backend_count(&self, service_name: &str, slot: Slot) -> usize {
        self.backends
            .get(service_name)
            .map(|svc| svc.pool(slot).endpoints.len())
            .unwrap_or(0)
    }

    pub fn has_instance(&self, instance_id: &str) -> bool {
        self.backends.values().any(|svc| {
            [&svc.blue, &svc.green]
                .iter()
                .any(|pool| pool.endpoints.iter().any(|b| b.instance_id == instance_id))
        })
    }
}

fn pick_slot(route: &CompiledRoute) -> Slot {
    let total = u64::from(route.blue_weight) + u64::from(route.green_weight);
    if total == 0 || route.green_weight == 0 {
        return Slot::Blue;
    }
    if route.blue_weight == 0 {
        return Slot::Green;
    }
    let n = route.weight_counter.fetch_add(1, Ordering::Relaxed) % total;
    if n < u64::from(route.blue_weight) {
        Slot::Blue
    } else {
        Slot::Green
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
    // A bare IPv6 literal (route config) can't carry a port; bracket it so it matches the
    // `[::1]` form clients send in Host.
    if trimmed.bytes().filter(|&b| b == b':').count() > 1 {
        return format!("[{trimmed}]");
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
        let now = Instant::now();
        Self::expire_in(&mut map, instance_id, now);
        Self::is_ejected_in(&map, instance_id, now)
    }

    /// Drops an expired ejection, which ends the instance's failure streak.
    fn expire_in(map: &mut HashMap<String, EjectionEntry>, instance_id: &str, now: Instant) {
        if map
            .get(instance_id)
            .and_then(|e| e.ejected_until)
            .is_some_and(|until| now >= until)
        {
            map.remove(instance_id);
        }
    }

    fn is_ejected_in(
        map: &HashMap<String, EjectionEntry>,
        instance_id: &str,
        now: Instant,
    ) -> bool {
        map.get(instance_id)
            .and_then(|e| e.ejected_until)
            .is_some_and(|until| now < until)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.lock().unwrap().len()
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
        assert_eq!(&*gw.service_name, "caper-gateway");
        assert_eq!(gw.endpoint.instance_id, "gw-1");

        // /api/healthz routes to caper-api and never selects draining instance
        for _ in 0..10 {
            let api = table
                .select_backend("caper.chat:443", "/api/healthz", None, &ej, &empty)
                .unwrap();
            assert_eq!(&*api.service_name, "caper-api");
            assert_eq!(api.endpoint.instance_id, "api-local");
        }

        // An authorized preview override (the proxy checks the preview token) reaches
        // the green slot before cutover.
        let preview = table
            .select_backend("caper.chat", "/api/healthz", Some(Slot::Green), &ej, &empty)
            .unwrap();
        assert_eq!(preview.endpoint.instance_id, "api-green");

        // / routes to caper-web on peer node-2
        let web = table
            .select_backend("caper.chat", "/login", None, &ej, &empty)
            .unwrap();
        assert_eq!(&*web.service_name, "caper-web");
        assert_eq!(web.endpoint.instance_id, "web-1");

        // Auto-register internal service-name routes (`<svc>` and `<svc>.cluster.internal`)
        let internal = table
            .select_backend("caper-api:8080", "/healthz", None, &ej, &empty)
            .unwrap();
        assert_eq!(&*internal.service_name, "caper-api");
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
        assert_eq!(&*fqdn.service_name, "caper-api");
        assert_eq!(fqdn.endpoint.instance_id, "api-local");

        // Prefix `/api` must not capture `/apix`, which falls through to `/`.
        let not_api = table
            .select_backend("caper.chat", "/apix", None, &ej, &empty)
            .unwrap();
        assert_eq!(&*not_api.service_name, "caper-web");
        let api_root = table
            .select_backend("caper.chat.", "/api", None, &ej, &empty)
            .unwrap();
        assert_eq!(&*api_root.service_name, "caper-api");

        // A preview override naming a slot with no healthy endpoints falls back to the
        // active slot instead of 503.
        let fallback = table
            .select_backend("caper.chat", "/login", Some(Slot::Green), &ej, &empty)
            .unwrap();
        assert_eq!(&*fallback.service_name, "caper-web");
        assert_eq!(fallback.endpoint.instance_id, "web-1");
    }

    fn instance(id: &str, service: &str, node: &str, slot: Slot, port: i32) -> Instance {
        let now = Utc::now();
        Instance {
            id: id.into(),
            service_name: service.into(),
            node_id: node.into(),
            slot,
            generation: 1,
            image: "img".into(),
            config_hash: "h".into(),
            secrets_digest: "".into(),
            host_port: Some(port),
            container_id: None,
            status: InstanceStatus::Healthy,
            exit_reason: None,
            exit_code: None,
            log_tail: None,
            drain_started_at: None,
            started_at: now,
            updated_at: now,
        }
    }

    fn route(id: i32, host: &str, path: &str, service: &str, blue: i16, green: i16) -> Route {
        Route {
            id,
            host: host.into(),
            path: path.into(),
            match_type: MatchType::Prefix,
            service_name: service.into(),
            blue_weight: blue,
            green_weight: green,
            preserve_host: true,
        }
    }

    #[test]
    fn round_robin_and_weights_are_per_service_and_per_route() {
        let mut snap = sample_snapshot();
        // Two services with two remote backends each, plus two 1:1 split routes.
        snap.instances = vec![
            instance("a1", "svc-a", "node-2", Slot::Blue, 31001),
            instance("a2", "svc-a", "node-2", Slot::Blue, 31002),
            instance("b1", "svc-b", "node-2", Slot::Blue, 31003),
            instance("b2", "svc-b", "node-2", Slot::Blue, 31004),
            instance("s-blue", "svc-s", "node-2", Slot::Blue, 31005),
            instance("s-green", "svc-s", "node-2", Slot::Green, 31006),
            instance("t-blue", "svc-t", "node-2", Slot::Blue, 31007),
            instance("t-green", "svc-t", "node-2", Slot::Green, 31008),
        ];
        snap.routes = vec![
            route(1, "a.test", "/", "svc-a", 100, 0),
            route(2, "b.test", "/", "svc-b", 100, 0),
            route(3, "s.test", "/", "svc-s", 1, 1),
            route(4, "t.test", "/", "svc-t", 1, 1),
        ];
        let table = RoutingTable::from_snapshot(&snap, "node-1");
        let ej = EjectionTracker::new(3, Duration::from_secs(10));
        let empty = HashSet::new();
        let pick = |host: &str| {
            table
                .select_backend(host, "/", None, &ej, &empty)
                .unwrap()
                .endpoint
                .instance_id
        };

        // Strictly interleaved requests must still rotate within each service.
        let mut seen_a = HashSet::new();
        let mut seen_b = HashSet::new();
        for _ in 0..4 {
            seen_a.insert(pick("a.test"));
            seen_b.insert(pick("b.test"));
        }
        assert_eq!(seen_a.len(), 2, "svc-a stuck on {seen_a:?}");
        assert_eq!(seen_b.len(), 2, "svc-b stuck on {seen_b:?}");

        // Interleaved requests across two split routes must still split each route.
        let mut seen_s = HashSet::new();
        let mut seen_t = HashSet::new();
        for _ in 0..4 {
            seen_s.insert(pick("s.test"));
            seen_t.insert(pick("t.test"));
        }
        assert_eq!(seen_s.len(), 2, "s.test stuck on {seen_s:?}");
        assert_eq!(seen_t.len(), 2, "t.test stuck on {seen_t:?}");
    }

    #[test]
    fn normalizes_ports_ipv6_trailing_dots_and_case() {
        assert_eq!(normalize_host("Caper.Chat:443"), "caper.chat");
        assert_eq!(normalize_host("caper.chat."), "caper.chat");
        assert_eq!(normalize_host("caper.chat.:8080"), "caper.chat");
        assert_eq!(normalize_host("[::1]:8080"), "[::1]");
        assert_eq!(normalize_host("[::1]"), "[::1]");
        assert_eq!(normalize_host("::1"), "[::1]");
        assert_eq!(normalize_host("[FE80::1]:80"), "[fe80::1]");
        assert_eq!(normalize_host("*"), "*");

        let mut snap = sample_snapshot();
        snap.routes.push(route(9, "::1", "/", "caper-web", 100, 0));
        let table = RoutingTable::from_snapshot(&snap, "node-1");
        let ej = EjectionTracker::new(3, Duration::from_secs(10));
        let empty = HashSet::new();
        let trailing_dot = table
            .select_backend("caper.chat.", "/api/x", None, &ej, &empty)
            .unwrap();
        assert_eq!(&*trailing_dot.service_name, "caper-api");
        let v6 = table
            .select_backend("[::1]:8080", "/", None, &ej, &empty)
            .unwrap();
        assert_eq!(&*v6.service_name, "caper-web");
    }

    #[test]
    fn prefix_match_requires_segment_boundary() {
        let table = RoutingTable::from_snapshot(&sample_snapshot(), "node-1");
        let api = table.match_route("caper.chat", "/api/users").unwrap();
        assert_eq!(&*api.service_name, "caper-api");
        assert_eq!(&*api.route_key, "caper.chat/api");
        assert_eq!(
            &*table
                .match_route("caper.chat", "/api")
                .unwrap()
                .service_name,
            "caper-api"
        );
        // `/apiary` is not under `/api`, so it falls through to `/`.
        assert_eq!(
            &*table
                .match_route("caper.chat", "/apiary")
                .unwrap()
                .service_name,
            "caper-web"
        );
    }

    #[test]
    fn ejection_expires_and_prunes_old_entries() {
        let ej = EjectionTracker::new(2, Duration::from_millis(20));
        ej.record_failure("i1");
        ej.record_failure("i1");
        assert!(ej.is_ejected("i1"));
        std::thread::sleep(Duration::from_millis(30));
        // An expired ejection ends the streak: one more failure doesn't eject again.
        assert!(!ej.is_ejected("i1"));
        ej.record_failure("i1");
        assert!(!ej.is_ejected("i1"));

        // Backend selection expires ejections the same way.
        let mut snap = sample_snapshot();
        snap.instances = vec![instance("e1", "svc-e", "node-2", Slot::Blue, 31009)];
        snap.routes = vec![route(1, "e.test", "/", "svc-e", 100, 0)];
        let table = RoutingTable::from_snapshot(&snap, "node-1");
        ej.record_failure("e1");
        ej.record_failure("e1");
        std::thread::sleep(Duration::from_millis(30));
        let empty = HashSet::new();
        table
            .select_backend("e.test", "/", None, &ej, &empty)
            .unwrap();
        ej.record_failure("e1");
        assert!(!ej.is_ejected("e1"));

        let ej = EjectionTracker::new(2, Duration::from_secs(10));
        ej.record_failure("ejected");
        ej.record_failure("ejected");
        for i in 0..1023 {
            ej.record_failure(&format!("old-{i}"));
        }
        // Only the still-ejected instance survives pruning.
        ej.record_failure("fresh");
        assert_eq!(ej.len(), 2, "stale entries were not pruned");
        assert!(ej.is_ejected("ejected"));
        assert!(!ej.is_ejected("fresh"));
    }
}
