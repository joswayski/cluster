pub mod bollard_impl;
pub mod memory;
pub mod oci;
pub mod stats;

use async_trait::async_trait;
use bytes::Bytes;
use std::collections::{BTreeMap, HashSet};
use std::pin::Pin;
use tokio::io::{AsyncRead, AsyncWrite};

#[derive(Debug, Clone)]
pub struct ContainerSpec {
    pub instance_id: String,
    pub service_name: String,
    pub image: String,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub container_port: Option<i32>,
    /// Bind address for the ephemeral host port (e.g. node VPC IP or 127.0.0.1).
    pub bind_ip: String,
    pub memory_mb: i32,
    /// cgroups v2 CPU weight (1..=10000); avoids Linux CFS hard throttling cliffs.
    pub cpu_weight: i32,
    /// Optional local scratch directory mounted at `/tmp` and `/var/tmp/scratch`.
    pub scratch_dir: Option<String>,
    /// Extra `/etc/hosts` entries (`"service:ip"`) for CoreDNS-free internal service calls via Pingora.
    pub extra_hosts: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct StartedContainer {
    pub container_id: String,
    pub host_port: Option<i32>,
}

#[derive(Debug, Clone)]
pub struct ContainerInspect {
    pub running: bool,
    pub oom_killed: bool,
    pub exit_code: Option<i32>,
    pub host_port: Option<i32>,
}

pub struct ExecStreams {
    pub output: Pin<Box<dyn AsyncRead + Send + Unpin>>,
    pub input: Pin<Box<dyn AsyncWrite + Send + Unpin>>,
}

pub type LogStream = Pin<Box<dyn futures_util::Stream<Item = anyhow::Result<Bytes>> + Send>>;

#[async_trait]
pub trait ContainerRuntime: Send + Sync {
    async fn pull_image(&self, image: &str) -> anyhow::Result<()>;
    async fn start_container(&self, spec: &ContainerSpec) -> anyhow::Result<StartedContainer>;
    async fn inspect_container(&self, container_id: &str) -> anyhow::Result<ContainerInspect>;
    /// Sends SIGTERM and waits up to `grace_seconds` before SIGKILL, then removes container.
    async fn stop_and_remove(&self, container_id: &str, grace_seconds: i64) -> anyhow::Result<()>;
    async fn tail_logs(&self, container_id: &str, lines: usize) -> anyhow::Result<String>;
    async fn stream_logs(
        &self,
        container_id: &str,
        tail: usize,
        follow: bool,
    ) -> anyhow::Result<LogStream>;
    async fn exec_interactive(
        &self,
        container_id: &str,
        cmd: Vec<String>,
        tty: bool,
    ) -> anyhow::Result<ExecStreams>;
    /// Prunes unused container images while keeping any image in `keep_images`.
    async fn prune_unused_images(&self, keep_images: &HashSet<String>) -> anyhow::Result<usize>;
    /// Removes stopped or orphaned service containers not in `live_container_ids`.
    async fn cleanup_orphans(
        &self,
        _live_container_ids: &HashSet<String>,
    ) -> anyhow::Result<usize> {
        Ok(0)
    }
    /// Fixed node-local bridge IP containers should use to reach local Pingora
    /// (immune to EC2 private VPC IP changes across node replacements).
    fn internal_proxy_ip(&self) -> Option<&str> {
        None
    }
    /// Prepares host networking (such as the `cluster0` bridge) before Pingora binds
    /// the internal gateway listener on `internal_proxy_ip()`.
    async fn ensure_network_ready(&self) -> anyhow::Result<()> {
        Ok(())
    }
    /// Updates `/etc/hosts` inside already-running containers in-place when services change,
    /// so new services resolve immediately with zero container restarts.
    async fn sync_hosts(&self, _extra_hosts: &[String]) -> anyhow::Result<()> {
        Ok(())
    }
    /// Current CPU and memory use of a running container, or `None` when this runtime
    /// can't read it.
    async fn container_stats(&self, _container_id: &str) -> Option<ContainerStats> {
        None
    }
}

pub use bollard_impl::BollardRuntime;
pub use memory::MemoryRuntime;
pub use oci::OciRuntime;
pub use stats::ContainerStats;
