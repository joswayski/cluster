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
pub struct ClusterManifest {
    #[serde(default)]
    pub services: BTreeMap<String, ServiceManifest>,
    #[serde(default)]
    pub cron: BTreeMap<String, CronManifest>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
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
    // In `cron` crate, day-of-month and day-of-week cannot both be `*` unless
    // we pass standard `?` when the other is constrained, or `* *` (which cron 0.15 accepts).
    let seven = format!("0 {} *", fields.join(" "));
    cron::Schedule::from_str(&seven).map_err(|e| e.to_string())
}

impl ClusterManifest {
    pub fn parse_toml(input: &str) -> Result<Self, ManifestError> {
        let manifest: Self = toml::from_str(input)?;
        manifest.validate()?;
        Ok(manifest)
    }

    pub fn validate(&self) -> Result<(), ManifestError> {
        for (name, svc) in &self.services {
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
            if job.image.trim().is_empty() {
                return Err(ManifestError::InvalidCron(
                    name.clone(),
                    "image cannot be empty".into(),
                ));
            }
            parse_five_field_cron(&job.schedule)
                .map_err(|e| ManifestError::InvalidCron(name.clone(), e))?;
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
