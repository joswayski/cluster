use crate::{
    ContainerInspect, ContainerRuntime, ContainerSpec, ExecStreams, LogStream, StartedContainer,
};
use anyhow::anyhow;
use async_trait::async_trait;
use bytes::Bytes;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicI32, Ordering};
use tokio::io::AsyncWriteExt;

#[derive(Debug, Clone)]
pub struct MemoryContainer {
    pub spec: ContainerSpec,
    pub running: bool,
    pub oom_killed: bool,
    pub exit_code: Option<i32>,
    pub host_port: Option<i32>,
    pub logs: String,
}

/// Deterministic in-memory runtime used by integration tests to verify
/// rolling deploys, blue-green cutovers, auto-rollbacks, drain ordering,
/// and CronJob concurrency without requiring a Docker/Podman daemon.
#[derive(Default)]
pub struct MemoryRuntime {
    next_port: AtomicI32,
    state: Mutex<MemoryState>,
}

#[derive(Default)]
struct MemoryState {
    containers: HashMap<String, MemoryContainer>,
    fail_images: HashSet<String>,
    oom_images: HashSet<String>,
    stopped_order: Vec<String>,
    pulled_images: HashSet<String>,
}

impl MemoryRuntime {
    pub fn new() -> Self {
        Self {
            next_port: AtomicI32::new(31_000),
            state: Mutex::new(MemoryState::default()),
        }
    }

    pub fn fail_image_pull(&self, image: &str) {
        self.state
            .lock()
            .unwrap()
            .fail_images
            .insert(image.to_string());
    }

    pub fn mark_image_oom(&self, image: &str) {
        self.state
            .lock()
            .unwrap()
            .oom_images
            .insert(image.to_string());
    }

    pub fn set_container_exited(&self, container_id: &str, exit_code: i32, oom: bool, logs: &str) {
        let mut st = self.state.lock().unwrap();
        if let Some(c) = st.containers.get_mut(container_id) {
            c.running = false;
            c.exit_code = Some(exit_code);
            c.oom_killed = oom;
            c.logs = logs.to_string();
        }
    }

    pub fn stopped_order(&self) -> Vec<String> {
        self.state.lock().unwrap().stopped_order.clone()
    }

    pub fn running_containers(&self) -> Vec<(String, MemoryContainer)> {
        self.state
            .lock()
            .unwrap()
            .containers
            .iter()
            .filter(|(_, c)| c.running)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }
}

#[async_trait]
impl ContainerRuntime for MemoryRuntime {
    async fn pull_image(&self, image: &str) -> anyhow::Result<()> {
        let mut st = self.state.lock().unwrap();
        if st.fail_images.contains(image) {
            return Err(anyhow!("simulated image pull failure for {image}"));
        }
        st.pulled_images.insert(image.to_string());
        Ok(())
    }

    async fn start_container(&self, spec: &ContainerSpec) -> anyhow::Result<StartedContainer> {
        let container_id = format!("mem-{}", uuid::Uuid::new_v4());
        let host_port = spec
            .container_port
            .map(|_| self.next_port.fetch_add(1, Ordering::Relaxed));

        let mut st = self.state.lock().unwrap();
        let oom = st.oom_images.contains(&spec.image);
        let entry = MemoryContainer {
            spec: spec.clone(),
            running: !oom,
            oom_killed: oom,
            exit_code: oom.then_some(137),
            host_port,
            logs: if oom {
                format!("fatal error: out of memory in {}\n", spec.image)
            } else {
                format!("started {} on port {:?}\n", spec.service_name, host_port)
            },
        };
        st.containers.insert(container_id.clone(), entry);
        Ok(StartedContainer {
            container_id,
            host_port,
        })
    }

    async fn inspect_container(&self, container_id: &str) -> anyhow::Result<ContainerInspect> {
        let st = self.state.lock().unwrap();
        let c = st
            .containers
            .get(container_id)
            .ok_or_else(|| anyhow!("container {container_id} not found"))?;
        Ok(ContainerInspect {
            running: c.running,
            oom_killed: c.oom_killed,
            exit_code: c.exit_code,
            host_port: c.host_port,
        })
    }

    async fn stop_and_remove(&self, container_id: &str, _grace_seconds: i64) -> anyhow::Result<()> {
        let mut st = self.state.lock().unwrap();
        let stopped_id = st.containers.get_mut(container_id).map(|c| {
            c.running = false;
            c.spec.instance_id.clone()
        });
        if let Some(id) = stopped_id {
            st.stopped_order.push(id);
        }
        Ok(())
    }

    async fn tail_logs(&self, container_id: &str, _lines: usize) -> anyhow::Result<String> {
        let st = self.state.lock().unwrap();
        Ok(st
            .containers
            .get(container_id)
            .map(|c| c.logs.clone())
            .unwrap_or_default())
    }

    async fn stream_logs(
        &self,
        container_id: &str,
        _tail: usize,
        _follow: bool,
    ) -> anyhow::Result<LogStream> {
        let text = self.tail_logs(container_id, 100).await?;
        let s = futures_util::stream::once(async move { Ok(Bytes::from(text)) });
        Ok(Box::pin(s))
    }

    async fn exec_interactive(
        &self,
        container_id: &str,
        cmd: Vec<String>,
        _tty: bool,
    ) -> anyhow::Result<ExecStreams> {
        let (out_rx, mut out_tx) = tokio::io::duplex(1024);
        let (_in_rx, in_tx) = tokio::io::duplex(1024);
        let line = format!("exec({container_id}): {}\n", cmd.join(" "));
        tokio::spawn(async move {
            let _ = out_tx.write_all(line.as_bytes()).await;
        });
        Ok(ExecStreams {
            output: Box::pin(out_rx),
            input: Box::pin(in_tx),
        })
    }

    async fn prune_unused_images(&self, keep_images: &HashSet<String>) -> anyhow::Result<usize> {
        let mut st = self.state.lock().unwrap();
        let before = st.pulled_images.len();
        st.pulled_images.retain(|img| keep_images.contains(img));
        Ok(before - st.pulled_images.len())
    }
}
