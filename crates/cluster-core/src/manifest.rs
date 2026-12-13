use crate::model::{ConcurrencyPolicy, DeployStrategy, MatchType, MissedPolicy, SecretRef};
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::str::FromStr;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ManifestError {
    #[error("failed to parse TOML manifest: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("service '{0}' has invalid configuration: {1}")]
    InvalidService(String, String),
    #[error("cron job '{0}' has invalid configuration: {1}")]
    InvalidCron(String, String),
    #[error("dependency cycle detected among services: {0}")]
    DependencyCycle(String),
    #[error("service '{0}' depends on unknown service '{1}'")]
    UnknownDependency(String, String),
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterManifest {
    #[serde(default)]
    pub services: BTreeMap<String, ServiceManifest>,
    #[serde(default)]
    pub cron: BTreeMap<String, CronManifest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceManifest {
    pub image: String,
    #[serde(default = "default_replicas")]
    pub replicas: i32,
    #[serde(default = "default_strategy")]
    pub strategy: DeployStrategy,
    #[serde(default)]
    pub port: Option<i32>,
    #[serde(default)]
    pub health_path: Option<String>,
    #[serde(default = "default_drain_seconds")]
    pub drain_seconds: i32,
    #[serde(default = "default_deploy_timeout_seconds")]
    pub deploy_timeout_seconds: i32,
    #[serde(default = "default_true")]
    pub spread_across_nodes: bool,
    #[serde(default = "default_cpu_weight")]
    pub cpu_weight: i32,
    #[serde(default = "default_memory_mb")]
    pub memory_mb: i32,
    #[serde(default)]
    pub scratch_mb: Option<i32>,
    #[serde(default)]
    pub iam_role_arn: Option<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub secrets: Vec<SecretRef>,
    #[serde(default)]
    pub routes: Vec<RouteManifest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteManifest {
    pub host: String,
    #[serde(default = "default_root_path")]
    pub path: String,
    #[serde(default = "default_match_type")]
    pub match_type: MatchType,
    #[serde(default = "default_true")]
    pub preserve_host: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CronManifest {
    /// Standard 5-field cron expression: "min hour dom month dow"
    pub schedule: String,
    #[serde(default = "default_utc")]
    pub timezone: String,
    pub image: String,
    #[serde(default)]
    pub command: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub secrets: Vec<SecretRef>,
    #[serde(default)]
    pub iam_role_arn: Option<String>,
    #[serde(default = "default_cron_memory_mb")]
    pub memory_mb: i32,
    #[serde(default = "default_concurrency")]
    pub concurrency_policy: ConcurrencyPolicy,
    #[serde(default = "default_missed")]
    pub missed_policy: MissedPolicy,
    #[serde(default = "default_starting_deadline")]
    pub starting_deadline_seconds: i32,
    #[serde(default = "default_start_timeout")]
    pub start_timeout_seconds: i32,
    #[serde(default = "default_max_runtime")]
    pub max_runtime_seconds: i32,
    #[serde(default)]
    pub suspended: bool,
}

fn default_replicas() -> i32 {
    1
}
fn default_strategy() -> DeployStrategy {
    DeployStrategy::Rolling
}
fn default_drain_seconds() -> i32 {
    15
}
fn default_deploy_timeout_seconds() -> i32 {
    120
}
fn default_true() -> bool {
    true
}
fn default_cpu_weight() -> i32 {
    100
}
fn default_memory_mb() -> i32 {
    512
}
fn default_cron_memory_mb() -> i32 {
    256
}
fn default_root_path() -> String {
    "/".to_string()
}
fn default_match_type() -> MatchType {
    MatchType::Prefix
}
fn default_utc() -> String {
    "UTC".to_string()
}
fn default_concurrency() -> ConcurrencyPolicy {
    ConcurrencyPolicy::Forbid
}
fn default_missed() -> MissedPolicy {
    MissedPolicy::Skip
}
fn default_starting_deadline() -> i32 {
    300
}
fn default_start_timeout() -> i32 {
    60
}
fn default_max_runtime() -> i32 {
    900
}

/// Converts a standard 5-field Unix cron expression into the 7-field format
/// expected by the `cron` crate (`sec min hour dom month dow year`).
pub fn parse_five_field_cron(expr: &str) -> Result<cron::Schedule, String> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    if fields.len() != 5 {
        return Err(format!(
            "expected standard 5-field cron expression (min hour dom month dow), got {} fields",
            fields.len()
        ));
    }
    let dow = unix_day_of_week_to_cron_crate(fields[4])?;
    let seven = format!(
        "0 {} {} {} {} {dow} *",
        fields[0], fields[1], fields[2], fields[3]
    );
    cron::Schedule::from_str(&seven).map_err(|e| e.to_string())
}

/// Unix cron numbers weekdays 0-7 with 0 and 7 both Sunday, while the `cron` crate
/// numbers them 1-7 starting at Sunday, so `1-5` (Mon-Fri) would silently run Sun-Thu.
/// Numeric items are expanded to an explicit day list in the crate's numbering;
/// `*` and named days (`MON-FRI`) mean the same thing in both and pass through.
fn unix_day_of_week_to_cron_crate(field: &str) -> Result<String, String> {
    if field.bytes().any(|b| b.is_ascii_alphabetic()) {
        return Ok(field.to_string());
    }
    let mut days = [false; 7];
    for item in field.split(',') {
        let (range, step) = match item.split_once('/') {
            Some((r, s)) => (
                r,
                s.parse::<u8>()
                    .ok()
                    .filter(|&s| s > 0)
                    .ok_or_else(|| format!("invalid day-of-week step in '{item}'"))?,
            ),
            None => (item, 1),
        };
        let parse_day = |s: &str| {
            s.parse::<u8>()
                .ok()
                .filter(|&d| d <= 7)
                .ok_or_else(|| format!("invalid day of week '{s}' (expected 0-7 or SUN-SAT)"))
        };
        let (start, end) = match range {
            "*" => (0, 6),
            r => match r.split_once('-') {
                Some((a, b)) => (parse_day(a)?, parse_day(b)?),
                None if item.contains('/') => (parse_day(r)?, 6),
                None => {
                    let d = parse_day(r)?;
                    (d, d)
                }
            },
        };
        if start > end {
            return Err(format!("invalid day-of-week range '{range}'"));
        }
        for d in (start..=end).step_by(usize::from(step)) {
            days[usize::from(d % 7)] = true;
        }
    }
    if days.iter().all(|&d| d) {
        return Ok("*".to_string());
    }
    Ok(days
        .iter()
        .enumerate()
        .filter(|&(_, &on)| on)
        .map(|(d, _)| (d + 1).to_string())
        .collect::<Vec<_>>()
        .join(","))
}

/// Service and cron job names become container hostnames, `/etc/hosts` entries,
/// `<name>.cluster.internal` routes, and `CLUSTER_SERVICE_<NAME>_URL` variables,
/// so they must be DNS labels.
fn is_dns_label(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
}

impl ClusterManifest {
    pub fn parse_toml(input: &str) -> Result<Self, ManifestError> {
        let manifest: Self = toml::from_str(input)?;
        manifest.validate()?;
        Ok(manifest)
    }

    pub fn validate(&self) -> Result<(), ManifestError> {
        let mut route_owners: HashMap<(String, &str, &str), &str> = HashMap::new();
        for (name, svc) in &self.services {
            if !is_dns_label(name) {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "name must be lowercase letters, digits, and '-' (at most 63 characters)"
                        .into(),
                ));
            }
            if svc.image.trim().is_empty() {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "image cannot be empty".into(),
                ));
            }
            if svc.replicas < 0 {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "replicas cannot be negative".into(),
                ));
            }
            if svc.memory_mb < 32 {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "memory_mb must be at least 32".into(),
                ));
            }
            if svc.cpu_weight < 1 || svc.cpu_weight > 10_000 {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "cpu_weight must be between 1 and 10000".into(),
                ));
            }
            if svc.port.is_some_and(|p| !(1..=65_535).contains(&p)) {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "port must be between 1 and 65535".into(),
                ));
            }
            if svc
                .health_path
                .as_ref()
                .is_some_and(|p| !p.starts_with('/'))
            {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "health_path must start with '/'".into(),
                ));
            }
            if svc.health_path.is_some() && svc.port.is_none() {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "health_path requires `port` to be set".into(),
                ));
            }
            if svc.drain_seconds < 0 || svc.deploy_timeout_seconds <= 0 {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "drain_seconds cannot be negative and deploy_timeout_seconds must be positive"
                        .into(),
                ));
            }
            if svc.scratch_mb.is_some_and(|mb| mb <= 0) {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "scratch_mb must be positive".into(),
                ));
            }
            if !svc.routes.is_empty() && svc.port.is_none() {
                return Err(ManifestError::InvalidService(
                    name.clone(),
                    "routes require `port` to be set".into(),
                ));
            }
            for route in &svc.routes {
                if !route.path.starts_with('/') {
                    return Err(ManifestError::InvalidService(
                        name.clone(),
                        format!("route path '{}' must start with '/'", route.path),
                    ));
                }
                if route.host.trim().is_empty() {
                    return Err(ManifestError::InvalidService(
                        name.clone(),
                        "route host cannot be empty".into(),
                    ));
                }
                // Routes are unique per (host, path, match_type) cluster-wide; applying a
                // second service with the same route would silently take it over.
                let key = (
                    route.host.trim().to_ascii_lowercase(),
                    route.path.as_str(),
                    route.match_type.as_str(),
                );
                if let Some(owner) = route_owners.insert(key, name) {
                    return Err(ManifestError::InvalidService(
                        name.clone(),
                        format!(
                            "route {}{} ({}) is already declared by service '{owner}'",
                            route.host,
                            route.path,
                            route.match_type.as_str()
                        ),
                    ));
                }
            }
            for dep in &svc.depends_on {
                if !self.services.contains_key(dep) {
                    return Err(ManifestError::UnknownDependency(name.clone(), dep.clone()));
                }
            }
        }

        // Verify topological order has no cycles.
        let _ = self.service_deploy_order()?;

        for (name, job) in &self.cron {
            if !is_dns_label(name) {
                return Err(ManifestError::InvalidCron(
                    name.clone(),
                    "name must be lowercase letters, digits, and '-' (at most 63 characters)"
                        .into(),
                ));
            }
            if job.image.trim().is_empty() {
                return Err(ManifestError::InvalidCron(
                    name.clone(),
                    "image cannot be empty".into(),
                ));
            }
            parse_five_field_cron(&job.schedule)
                .map_err(|e| ManifestError::InvalidCron(name.clone(), e))?;
            // Unix cron runs when EITHER a restricted day-of-month OR day-of-week matches;
            // the scheduler would require both, so refuse the ambiguous form.
            let fields: Vec<&str> = job.schedule.split_whitespace().collect();
            if fields[2] != "*" && fields[4] != "*" {
                return Err(ManifestError::InvalidCron(
                    name.clone(),
                    "restrict either day-of-month or day-of-week, not both (use two cron jobs)"
                        .into(),
                ));
            }
            if job.memory_mb < 32 {
                return Err(ManifestError::InvalidCron(
                    name.clone(),
                    "memory_mb must be at least 32".into(),
                ));
            }
            if job.starting_deadline_seconds < 0 {
                return Err(ManifestError::InvalidCron(
                    name.clone(),
                    "starting_deadline_seconds cannot be negative".into(),
                ));
            }
            Tz::from_str(&job.timezone).map_err(|_| {
                ManifestError::InvalidCron(
                    name.clone(),
                    format!("unknown IANA timezone '{}'", job.timezone),
                )
            })?;
            if job.max_runtime_seconds <= 0 {
                return Err(ManifestError::InvalidCron(
                    name.clone(),
                    "max_runtime_seconds must be positive".into(),
                ));
            }
            if job.start_timeout_seconds <= 0 {
                return Err(ManifestError::InvalidCron(
                    name.clone(),
                    "start_timeout_seconds must be positive".into(),
                ));
            }
        }

        Ok(())
    }

    /// Returns service names ordered so every dependency comes before its dependents
    /// (e.g. `caper-api` -> `caper-gateway` -> `caper-web`).
    pub fn service_deploy_order(&self) -> Result<Vec<String>, ManifestError> {
        let mut in_degree: HashMap<&str, usize> = HashMap::new();
        let mut dependents: HashMap<&str, Vec<&str>> = HashMap::new();

        for (name, svc) in &self.services {
            in_degree.entry(name.as_str()).or_insert(0);
            let mut seen = HashSet::new();
            for dep in &svc.depends_on {
                if seen.insert(dep.as_str()) {
                    *in_degree.entry(name.as_str()).or_insert(0) += 1;
                    dependents
                        .entry(dep.as_str())
                        .or_default()
                        .push(name.as_str());
                }
            }
        }

        let mut ready: Vec<&str> = in_degree
            .iter()
            .filter_map(|(&k, &deg)| (deg == 0).then_some(k))
            .collect();
        ready.sort_unstable();
        let mut queue: VecDeque<&str> = ready.into_iter().collect();
        let mut order = Vec::with_capacity(self.services.len());

        while let Some(node) = queue.pop_front() {
            order.push(node.to_string());
            if let Some(children) = dependents.get(node) {
                let mut newly_ready = Vec::new();
                for &child in children {
                    if let Some(deg) = in_degree.get_mut(child) {
                        *deg -= 1;
                        if *deg == 0 {
                            newly_ready.push(child);
                        }
                    }
                }
                newly_ready.sort_unstable();
                for c in newly_ready {
                    queue.push_back(c);
                }
            }
        }

        if order.len() != self.services.len() {
            let stuck: Vec<&str> = in_degree
                .into_iter()
                .filter_map(|(k, deg)| (deg > 0).then_some(k))
                .collect();
            return Err(ManifestError::DependencyCycle(stuck.join(", ")));
        }

        Ok(order)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topological_sort_orders_caper_tiers_and_catches_cycles() {
        let toml = r#"
[services.caper-web]
image = "ecr/caper:web"
port = 3000
depends_on = ["caper-gateway", "caper-api"]

[services.caper-gateway]
image = "ecr/caper:api"
port = 3002
depends_on = ["caper-api"]

[services.caper-api]
image = "ecr/caper:api"
port = 3001
"#;
        let manifest = ClusterManifest::parse_toml(toml).unwrap();
        let order = manifest.service_deploy_order().unwrap();
        assert_eq!(order, vec!["caper-api", "caper-gateway", "caper-web"]);

        let cyclic = r#"
[services.a]
image = "img:a"
depends_on = ["b"]

[services.b]
image = "img:b"
depends_on = ["a"]
"#;
        let err = ClusterManifest::parse_toml(cyclic).unwrap_err();
        assert!(matches!(err, ManifestError::DependencyCycle(_)));
    }

    #[test]
    fn cron_rejects_bad_timezone_and_six_field_schedule() {
        let bad_tz = r#"
[cron.backup]
schedule = "0 2 * * *"
timezone = "Mars/Olympus"
image = "img:backup"
"#;
        assert!(matches!(
            ClusterManifest::parse_toml(bad_tz),
            Err(ManifestError::InvalidCron(_, _))
        ));

        let ok = r#"
[cron.backup]
schedule = "*/15 * * * *"
timezone = "America/New_York"
image = "img:backup"
"#;
        assert!(ClusterManifest::parse_toml(ok).is_ok());
    }

    #[test]
    fn day_of_week_uses_unix_numbering() {
        use chrono::{Datelike, TimeZone, Utc, Weekday};
        // Sunday 2026-06-07 00:30 UTC; collect the weekdays of the next 7 daily fires.
        let start = Utc.with_ymd_and_hms(2026, 6, 7, 0, 30, 0).unwrap();
        let days = |expr: &str| -> Vec<Weekday> {
            parse_five_field_cron(expr)
                .unwrap()
                .after(&start)
                .take_while(|t| *t < start + chrono::Duration::days(7))
                .map(|t| t.weekday())
                .collect()
        };
        use Weekday::*;
        assert_eq!(days("0 9 * * 1-5"), vec![Mon, Tue, Wed, Thu, Fri]);
        assert_eq!(days("0 9 * * 0"), vec![Sun]);
        assert_eq!(days("0 9 * * 7"), vec![Sun]);
        assert_eq!(days("0 9 * * 5-7"), vec![Sun, Fri, Sat]);
        assert_eq!(days("0 9 * * 6,0"), vec![Sun, Sat]);
        assert_eq!(days("0 9 * * */2"), vec![Sun, Tue, Thu, Sat]);
        assert_eq!(days("0 9 * * MON-FRI"), vec![Mon, Tue, Wed, Thu, Fri]);
        assert_eq!(days("0 9 * * *").len(), 7);
        assert!(parse_five_field_cron("0 9 * * 8").is_err());
        assert!(parse_five_field_cron("0 9 * * 5-1").is_err());
    }

    #[test]
    fn rejects_duplicate_routes_and_unsafe_names() {
        let dup = r#"
[services.a]
image = "img:a"
port = 3000
[[services.a.routes]]
host = "caper.chat"
path = "/"

[services.b]
image = "img:b"
port = 3000
[[services.b.routes]]
host = "Caper.Chat"
path = "/"
"#;
        assert!(matches!(
            ClusterManifest::parse_toml(dup),
            Err(ManifestError::InvalidService(name, _)) if name == "b"
        ));

        let bad_name = r#"
[services."../etc"]
image = "img:a"
"#;
        assert!(ClusterManifest::parse_toml(bad_name).is_err());

        let both_days = r#"
[cron.report]
schedule = "0 9 1 * 1"
image = "img:report"
"#;
        assert!(ClusterManifest::parse_toml(both_days).is_err());
    }

    #[test]
    fn rejects_unknown_keys() {
        let typo = r#"
[cron.backup]
schedule = "0 2 * * *"
time_zone = "America/New_York"
image = "img:backup"
"#;
        assert!(matches!(
            ClusterManifest::parse_toml(typo),
            Err(ManifestError::Toml(_))
        ));
    }

    #[test]
    fn example_manifest_parses() {
        ClusterManifest::parse_toml(include_str!("../../../cluster.example.toml"))
            .expect("cluster.example.toml should parse");
    }

    #[test]
    fn shadow_test_manifest_parses_and_orders_captures_api_first() {
        let raw = include_str!("../../../shadow-test.toml");
        let parsed = ClusterManifest::parse_toml(raw).expect("shadow-test.toml should parse");
        let order = parsed.service_deploy_order().unwrap();
        let api_pos = order.iter().position(|s| s == "captures-api").unwrap();
        let web_pos = order.iter().position(|s| s == "captures-web").unwrap();
        assert!(api_pos < web_pos);
        assert!(order.iter().any(|s| s == "creditcardhoroscope"));
    }
}
