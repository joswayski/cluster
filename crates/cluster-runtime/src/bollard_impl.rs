use crate::{
    ContainerInspect, ContainerRuntime, ContainerSpec, ContainerStats, ExecStreams, LogStream,
    StartedContainer,
};
use anyhow::{Context, anyhow};
use async_trait::async_trait;
use base64::Engine;
use bollard::Docker;
use bollard::auth::DockerCredentials;
use bollard::container::{
    Config, CreateContainerOptions, LogOutput, LogsOptions, RemoveContainerOptions,
    StartContainerOptions, StatsOptions, StopContainerOptions,
};
use bollard::exec::{CreateExecOptions, StartExecOptions, StartExecResults};
use bollard::image::{CreateImageOptions, ListImagesOptions, RemoveImageOptions};
use bollard::models::{HostConfig, PortBinding};
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt};
use std::collections::{HashMap, HashSet};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{debug, info, warn};

/// Talks to socket-activated Podman (`/run/podman/podman.sock`) or Docker
/// (`/var/run/docker.sock`) over its Unix socket via `bollard`.
pub struct BollardRuntime {
    client: Docker,
}

impl BollardRuntime {
    pub fn connect_socket(socket_path: &str) -> anyhow::Result<Self> {
        let client = Docker::connect_with_socket(socket_path, 120, bollard::API_DEFAULT_VERSION)
            .with_context(|| format!("connecting to container socket {socket_path}"))?;
        Ok(Self { client })
    }

    pub fn connect_default() -> anyhow::Result<Self> {
        let podman = "/run/podman/podman.sock";
        if std::path::Path::new(podman).exists() {
            return Self::connect_socket(podman);
        }
        let client = Docker::connect_with_local_defaults()
            .context("connecting to local Podman/Docker socket")?;
        Ok(Self { client })
    }

    async fn ecr_credentials_for(&self, image: &str) -> Option<DockerCredentials> {
        if !image.contains(".dkr.ecr.") || !image.contains(".amazonaws.com/") {
            return None;
        }
        let sdk_cfg = aws_config::load_from_env().await;
        let ecr = aws_sdk_ecr::Client::new(&sdk_cfg);
        let resp = match ecr.get_authorization_token().send().await {
            Ok(r) => r,
            Err(err) => {
                warn!(error = %err, "failed to fetch AWS ECR authorization token");
                return None;
            }
        };
        let auth = resp.authorization_data().first()?;
        let token_b64 = auth.authorization_token()?;
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(token_b64)
            .ok()?;
        let pair = String::from_utf8(decoded).ok()?;
        let (username, password) = pair.split_once(':')?;
        Some(DockerCredentials {
            username: Some(username.to_string()),
            password: Some(password.to_string()),
            serveraddress: auth.proxy_endpoint().map(ToString::to_string),
            ..Default::default()
        })
    }
}

#[async_trait]
impl ContainerRuntime for BollardRuntime {
    async fn pull_image(&self, image: &str) -> anyhow::Result<()> {
        let creds = self.ecr_credentials_for(image).await;
        let opts = CreateImageOptions {
            from_image: image,
            ..Default::default()
        };
        let mut stream = self.client.create_image(Some(opts), None, creds);
        while let Some(item) = stream.next().await {
            let info = item.with_context(|| format!("pulling image {image}"))?;
            if let Some(status) = info.status {
                debug!(image, status, "image pull progress");
            }
        }
        Ok(())
    }

    async fn start_container(&self, spec: &ContainerSpec) -> anyhow::Result<StartedContainer> {
        let mut env_vec: Vec<String> = spec.env.iter().map(|(k, v)| format!("{k}={v}")).collect();
        env_vec.sort();

        let mut port_bindings: HashMap<String, Option<Vec<PortBinding>>> = HashMap::new();
        let mut exposed_ports: HashMap<String, HashMap<(), ()>> = HashMap::new();
        if let Some(cport) = spec.container_port {
            let key = format!("{cport}/tcp");
            exposed_ports.insert(key.clone(), HashMap::new());
            port_bindings.insert(
                key,
                Some(vec![PortBinding {
                    host_ip: Some(spec.bind_ip.clone()),
                    // Port 0 tells Podman/Docker to assign an ephemeral free host port.
                    host_port: Some("0".to_string()),
                }]),
            );
        }

        let mut binds = Vec::new();
        if let Some(scratch) = &spec.scratch_dir {
            std::fs::create_dir_all(scratch)
                .with_context(|| format!("creating scratch dir {scratch}"))?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(scratch, std::fs::Permissions::from_mode(0o1777));
            }
            // Same layout as the OCI runtime: `/tmp` and `/var/tmp/scratch` both live on the
            // host scratch disk, so large temp files never fill the container's writable layer.
            binds.push(format!("{scratch}:/tmp:rw"));
            binds.push(format!("{scratch}:/var/tmp/scratch:rw"));
        }

        // Strict per-container log rotation so EBS disks never fill up silently.
        let mut log_opts = HashMap::new();
        log_opts.insert("max-size".to_string(), "25m".to_string());
        log_opts.insert("max-file".to_string(), "3".to_string());

        let mut labels = HashMap::new();
        labels.insert("cluster.managed".to_string(), "true".to_string());
        labels.insert("cluster.service".to_string(), spec.service_name.clone());
        labels.insert("cluster.instance".to_string(), spec.instance_id.clone());

        // Map cgroups v2 weight (1..=10000) to Docker/Podman CpuShares (2..=262144),
        // deliberately setting no hard CFS CpuQuota so idle nodes never throttle latency.
        let cpu_shares = (spec.cpu_weight as i64).clamp(2, 10_000) * 10;

        let host_config = HostConfig {
            memory: Some(i64::from(spec.memory_mb) * 1024 * 1024),
            cpu_shares: Some(cpu_shares),
            port_bindings: (!port_bindings.is_empty()).then_some(port_bindings),
            binds: (!binds.is_empty()).then_some(binds),
            extra_hosts: (!spec.extra_hosts.is_empty()).then_some(spec.extra_hosts.clone()),
            log_config: Some(bollard::models::HostConfigLogConfig {
                typ: Some("json-file".to_string()),
                config: Some(log_opts),
            }),
            ..Default::default()
        };

        let container_name = format!("cluster-{}-{}", spec.service_name, spec.instance_id);
        let config = Config {
            image: Some(spec.image.clone()),
            cmd: (!spec.command.is_empty()).then_some(spec.command.clone()),
            env: Some(env_vec),
            labels: Some(labels),
            exposed_ports: (!exposed_ports.is_empty()).then_some(exposed_ports),
            host_config: Some(host_config),
            ..Default::default()
        };

        let created = self
            .client
            .create_container(
                Some(CreateContainerOptions {
                    name: container_name,
                    platform: None,
                }),
                config,
            )
            .await
            .context("creating container")?;

        let started = self
            .client
            .start_container(&created.id, None::<StartContainerOptions<String>>)
            .await
            .context("starting container");
        let inspected = match started {
            Ok(()) => self.inspect_container(&created.id).await,
            Err(err) => Err(err),
        };
        let inspected = match inspected {
            Ok(inspected) => inspected,
            Err(err) => {
                // The caller never learns this container's ID, so nothing else would remove it.
                let _ = self.stop_and_remove(&created.id, 0).await;
                return Err(err);
            }
        };
        info!(
            service = %spec.service_name,
            instance = %spec.instance_id,
            container = %created.id,
            host_port = ?inspected.host_port,
            "started container"
        );

        Ok(StartedContainer {
            container_id: created.id,
            host_port: inspected.host_port,
        })
    }

    async fn inspect_container(&self, container_id: &str) -> anyhow::Result<ContainerInspect> {
        let info = self
            .client
            .inspect_container(container_id, None)
            .await
            .with_context(|| format!("inspecting container {container_id}"))?;
        let state = info.state.unwrap_or_default();
        let host_port = info
            .network_settings
            .and_then(|ns| ns.ports)
            .and_then(|ports| {
                ports
                    .into_values()
                    .flatten()
                    .flatten()
                    .find_map(|b| b.host_port.and_then(|p| p.parse::<i32>().ok()))
            });
        Ok(ContainerInspect {
            running: state.running.unwrap_or(false),
            oom_killed: state.oom_killed.unwrap_or(false),
            exit_code: state.exit_code.map(|c| c as i32),
            host_port,
        })
    }

    async fn container_stats(&self, container_id: &str) -> Option<ContainerStats> {
        let options = StatsOptions {
            stream: false,
            one_shot: true,
        };
        let stats = self
            .client
            .stats(container_id, Some(options))
            .next()
            .await?
            .ok()?;
        Some(ContainerStats {
            // Docker reports CPU time in nanoseconds.
            cpu_usage_usec: stats.cpu_stats.cpu_usage.total_usage / 1000,
            memory_bytes: stats.memory_stats.usage?,
            memory_limit_bytes: stats.memory_stats.limit,
        })
    }

    async fn stop_and_remove(&self, container_id: &str, grace_seconds: i64) -> anyhow::Result<()> {
        let _ = self
            .client
            .stop_container(
                container_id,
                Some(StopContainerOptions { t: grace_seconds }),
            )
            .await;
        let _ = self
            .client
            .remove_container(
                container_id,
                Some(RemoveContainerOptions {
                    force: true,
                    v: true,
                    ..Default::default()
                }),
            )
            .await;
        Ok(())
    }

    async fn tail_logs(&self, container_id: &str, lines: usize) -> anyhow::Result<String> {
        let opts = LogsOptions::<String> {
            stdout: true,
            stderr: true,
            tail: lines.to_string(),
            timestamps: false,
            ..Default::default()
        };
        let mut out = String::new();
        let mut stream = self.client.logs(container_id, Some(opts));
        while let Some(chunk) = stream.next().await {
            if let Ok(log) = chunk {
                out.push_str(&log_output_to_string(log));
            }
        }
        Ok(out)
    }

    async fn stream_logs(
        &self,
        container_id: &str,
        tail: usize,
        follow: bool,
    ) -> anyhow::Result<LogStream> {
        let opts = LogsOptions::<String> {
            stdout: true,
            stderr: true,
            follow,
            tail: tail.to_string(),
            timestamps: true,
            ..Default::default()
        };
        let stream = self
            .client
            .logs(container_id, Some(opts))
            .map_ok(|item| Bytes::from(log_output_to_string(item)))
            .map_err(|e| anyhow!(e));
        Ok(Box::pin(stream))
    }

    async fn exec_interactive(
        &self,
        container_id: &str,
        cmd: Vec<String>,
        tty: bool,
    ) -> anyhow::Result<ExecStreams> {
        let exec = self
            .client
            .create_exec(
                container_id,
                CreateExecOptions {
                    attach_stdin: Some(true),
                    attach_stdout: Some(true),
                    attach_stderr: Some(true),
                    tty: Some(tty),
                    cmd: Some(cmd),
                    ..Default::default()
                },
            )
            .await
            .context("creating container exec")?;

        let started = self
            .client
            .start_exec(
                &exec.id,
                Some(StartExecOptions {
                    detach: false,
                    tty,
                    ..Default::default()
                }),
            )
            .await
            .context("starting container exec")?;

        match started {
            StartExecResults::Attached {
                mut output,
                mut input,
            } => {
                let (out_rx, mut out_tx) = tokio::io::duplex(16 * 1024);
                let (mut in_rx, in_tx) = tokio::io::duplex(16 * 1024);

                tokio::spawn(async move {
                    while let Some(Ok(msg)) = output.next().await {
                        let bytes = msg.into_bytes();
                        if out_tx.write_all(&bytes).await.is_err() {
                            break;
                        }
                    }
                });

                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match in_rx.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if input.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                                let _ = input.flush().await;
                            }
                        }
                    }
                });

                Ok(ExecStreams {
                    output: Box::pin(out_rx),
                    input: Box::pin(in_tx),
                })
            }
            StartExecResults::Detached => Err(anyhow!("exec unexpectedly started detached")),
        }
    }

    async fn prune_unused_images(&self, keep_images: &HashSet<String>) -> anyhow::Result<usize> {
        let images = self
            .client
            .list_images(Some(ListImagesOptions::<String>::default()))
            .await?;
        let mut removed = 0usize;
        for img in images {
            let referenced = img.repo_tags.iter().any(|t| keep_images.contains(t))
                || img.repo_digests.iter().any(|d| keep_images.contains(d));
            if referenced {
                continue;
            }
            if self
                .client
                .remove_image(
                    &img.id,
                    Some(RemoveImageOptions {
                        force: false,
                        noprune: false,
                    }),
                    None,
                )
                .await
                .is_ok()
            {
                removed += 1;
            }
        }
        Ok(removed)
    }
}

fn log_output_to_string(log: LogOutput) -> String {
    match log {
        LogOutput::StdOut { message }
        | LogOutput::StdErr { message }
        | LogOutput::Console { message }
        | LogOutput::StdIn { message } => String::from_utf8_lossy(&message).into_owned(),
    }
}
