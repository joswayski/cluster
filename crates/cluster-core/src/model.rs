use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NodeStatus {
    Ready,
    Draining,
    Offline,
}

impl NodeStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Draining => "draining",
            Self::Offline => "offline",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "ready" => Some(Self::Ready),
            "draining" => Some(Self::Draining),
            "offline" => Some(Self::Offline),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Node {
    pub id: String,
    pub vpc_ip: String,
    pub tailscale_ip: Option<String>,
    pub admin_port: i32,
    pub az: String,
    pub status: NodeStatus,
    pub cpu_millicores: i32,
    pub memory_mb: i32,
    pub agent_version: String,
    pub last_heartbeat_at: DateTime<Utc>,
}

impl Node {
    pub fn admin_base_url(&self) -> String {
        let host = self.tailscale_ip.as_deref().unwrap_or(&self.vpc_ip);
        format!("http://{host}:{}", self.admin_port)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeployStrategy {
    Rolling,
    BlueGreen,
}

impl DeployStrategy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Rolling => "rolling",
            Self::BlueGreen => "blue-green",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "rolling" => Some(Self::Rolling),
            "blue-green" | "blue_green" => Some(Self::BlueGreen),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Slot {
    Blue,
    Green,
}

impl Slot {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Blue => "blue",
            Self::Green => "green",
        }
    }

    pub fn other(&self) -> Self {
        match self {
            Self::Blue => Self::Green,
            Self::Green => Self::Blue,
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "blue" => Some(Self::Blue),
            "green" => Some(Self::Green),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SecretRef {
    pub env: String,
    pub secret_id: String,
    /// Optional key within a JSON secret payload in AWS Secrets Manager.
    /// If omitted, the entire secret string is injected.
    #[serde(default)]
    pub json_key: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Service {
    pub name: String,
    pub image: String,
    pub replicas: i32,
    pub strategy: DeployStrategy,
    pub active_slot: Slot,
    pub container_port: Option<i32>,
    pub health_path: Option<String>,
    pub drain_seconds: i32,
    pub deploy_timeout_seconds: i32,
    pub spread_across_nodes: bool,
    pub cpu_weight: i32,
    pub memory_mb: i32,
    pub scratch_mb: Option<i32>,
    pub iam_role_arn: Option<String>,
    pub depends_on: Vec<String>,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub secret_refs: Vec<SecretRef>,
    pub secrets_digest: String,
    pub config_hash: String,
    pub desired_generation: i64,
    pub previous_image: Option<String>,
    pub updated_at: DateTime<Utc>,
}

/// Everything a service's containers run with (the inputs to `compute_config_hash` except
/// the live secrets digest). Saved before each change so a rollback restores all of it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServiceRuntimeSpec {
    pub image: String,
    pub container_port: Option<i32>,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub secret_refs: Vec<SecretRef>,
    pub iam_role_arn: Option<String>,
    pub memory_mb: i32,
    pub cpu_weight: i32,
    pub scratch_mb: Option<i32>,
}

impl ServiceRuntimeSpec {
    pub fn config_hash(&self, secrets_digest: &str) -> String {
        compute_config_hash(
            &self.image,
            self.container_port,
            &self.command,
            &self.env,
            &self.secret_refs,
            secrets_digest,
            self.iam_role_arn.as_deref(),
            self.memory_mb,
            self.cpu_weight,
            self.scratch_mb,
        )
    }
}

impl Service {
    pub fn runtime_spec(&self) -> ServiceRuntimeSpec {
        ServiceRuntimeSpec {
            image: self.image.clone(),
            container_port: self.container_port,
            command: self.command.clone(),
            env: self.env.clone(),
            secret_refs: self.secret_refs.clone(),
            iam_role_arn: self.iam_role_arn.clone(),
            memory_mb: self.memory_mb,
            cpu_weight: self.cpu_weight,
            scratch_mb: self.scratch_mb,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstanceStatus {
    Starting,
    Healthy,
    Draining,
    Stopped,
    Failed,
}

impl InstanceStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Healthy => "healthy",
            Self::Draining => "draining",
            Self::Stopped => "stopped",
            Self::Failed => "failed",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "starting" => Some(Self::Starting),
            "healthy" => Some(Self::Healthy),
            "draining" => Some(Self::Draining),
            "stopped" => Some(Self::Stopped),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }

    pub fn is_live(&self) -> bool {
        matches!(self, Self::Starting | Self::Healthy | Self::Draining)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Instance {
    pub id: String,
    pub service_name: String,
    pub node_id: String,
    pub slot: Slot,
    pub generation: i64,
    pub image: String,
    pub config_hash: String,
    pub secrets_digest: String,
    pub host_port: Option<i32>,
    pub container_id: Option<String>,
    pub status: InstanceStatus,
    pub exit_reason: Option<String>,
    pub exit_code: Option<i32>,
    pub log_tail: Option<String>,
    pub drain_started_at: Option<DateTime<Utc>>,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchType {
    Exact,
    Prefix,
}

impl MatchType {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Exact => "exact",
            Self::Prefix => "prefix",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "exact" => Some(Self::Exact),
            "prefix" => Some(Self::Prefix),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Route {
    pub id: i32,
    pub host: String,
    pub path: String,
    pub match_type: MatchType,
    pub service_name: String,
    pub blue_weight: i16,
    pub green_weight: i16,
    pub preserve_host: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeploymentStatus {
    InProgress,
    AwaitingCutover,
    Succeeded,
    RolledBack,
    Failed,
}

impl DeploymentStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::InProgress => "in_progress",
            Self::AwaitingCutover => "awaiting_cutover",
            Self::Succeeded => "succeeded",
            Self::RolledBack => "rolled_back",
            Self::Failed => "failed",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "in_progress" => Some(Self::InProgress),
            "awaiting_cutover" => Some(Self::AwaitingCutover),
            "succeeded" => Some(Self::Succeeded),
            "rolled_back" => Some(Self::RolledBack),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Deployment {
    pub id: i64,
    pub service_name: String,
    pub from_image: Option<String>,
    pub to_image: String,
    pub strategy: DeployStrategy,
    pub target_slot: Slot,
    pub generation: i64,
    pub status: DeploymentStatus,
    pub failure_reason: Option<String>,
    pub failure_log_tail: Option<String>,
    pub created_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConcurrencyPolicy {
    Forbid,
    Allow,
    Replace,
}

impl ConcurrencyPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Forbid => "forbid",
            Self::Allow => "allow",
            Self::Replace => "replace",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "forbid" => Some(Self::Forbid),
            "allow" => Some(Self::Allow),
            "replace" => Some(Self::Replace),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MissedPolicy {
    Skip,
    RunLatest,
}

impl MissedPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Skip => "skip",
            Self::RunLatest => "run_latest",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "skip" => Some(Self::Skip),
            "run_latest" => Some(Self::RunLatest),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronJob {
    pub name: String,
    pub schedule: String,
    pub timezone: String,
    pub image: String,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub secret_refs: Vec<SecretRef>,
    pub iam_role_arn: Option<String>,
    pub memory_mb: i32,
    pub concurrency_policy: ConcurrencyPolicy,
    pub missed_policy: MissedPolicy,
    pub starting_deadline_seconds: i32,
    pub start_timeout_seconds: i32,
    pub max_runtime_seconds: i32,
    pub suspended: bool,
    pub last_scheduled_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CronRunStatus {
    Starting,
    Running,
    Succeeded,
    Failed,
    TimedOut,
}

impl CronRunStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::TimedOut => "timed_out",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "starting" => Some(Self::Starting),
            "running" => Some(Self::Running),
            "succeeded" => Some(Self::Succeeded),
            "failed" => Some(Self::Failed),
            "timed_out" => Some(Self::TimedOut),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CronRun {
    pub id: i64,
    pub cron_job_name: String,
    pub scheduled_at: DateTime<Utc>,
    pub node_id: String,
    pub container_id: Option<String>,
    pub status: CronRunStatus,
    pub exit_code: Option<i32>,
    pub log_tail: Option<String>,
    pub started_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterEvent {
    pub id: i64,
    pub kind: String,
    pub service_name: Option<String>,
    pub node_id: Option<String>,
    pub instance_id: Option<String>,
    pub message: String,
    pub metadata: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterSnapshot {
    pub revision: i64,
    pub captured_at: DateTime<Utc>,
    pub nodes: Vec<Node>,
    pub services: Vec<Service>,
    pub instances: Vec<Instance>,
    pub routes: Vec<Route>,
}

/// Computes a deterministic SHA-256 hash of every runtime input that should
/// trigger a rolling replacement when changed.
#[allow(clippy::too_many_arguments)]
pub fn compute_config_hash(
    image: &str,
    container_port: Option<i32>,
    command: &[String],
    env: &BTreeMap<String, String>,
    secret_refs: &[SecretRef],
    secrets_digest: &str,
    iam_role_arn: Option<&str>,
    memory_mb: i32,
    cpu_weight: i32,
    scratch_mb: Option<i32>,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(image.as_bytes());
    hasher.update(b"\0");
    hasher.update(container_port.unwrap_or(0).to_le_bytes());
    for arg in command {
        hasher.update(arg.as_bytes());
        hasher.update(b"\0");
    }
    hasher.update(b"ENV\0");
    for (k, v) in env {
        hasher.update(k.as_bytes());
        hasher.update(b"=");
        hasher.update(v.as_bytes());
        hasher.update(b"\0");
    }
    hasher.update(b"SECRETS\0");
    for s in secret_refs {
        hasher.update(s.env.as_bytes());
        hasher.update(b":");
        hasher.update(s.secret_id.as_bytes());
        hasher.update(b"#");
        if let Some(key) = &s.json_key {
            hasher.update(key.as_bytes());
        }
        hasher.update(b"\0");
    }
    hasher.update(secrets_digest.as_bytes());
    hasher.update(b"\0");
    if let Some(arn) = iam_role_arn {
        hasher.update(arn.as_bytes());
    }
    hasher.update(memory_mb.to_le_bytes());
    hasher.update(cpu_weight.to_le_bytes());
    hasher.update(scratch_mb.unwrap_or(0).to_le_bytes());
    let digest = hasher.finalize();
    hex_encode(&digest[..12])
}

pub fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
