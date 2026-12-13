use crate::{
    ContainerInspect, ContainerRuntime, ContainerSpec, ContainerStats, ExecStreams, LogStream,
    StartedContainer,
};
use anyhow::{Context, anyhow};
use async_trait::async_trait;
use bytes::Bytes;
use flate2::read::GzDecoder;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::net::{IpAddr, TcpListener};
use std::path::{Component, Path, PathBuf};
use std::process::Stdio;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU16, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tracing::{debug, info, warn};

const MANIFEST_ACCEPT: &str = "application/vnd.oci.image.index.v1+json, \
    application/vnd.docker.distribution.manifest.list.v2+json, \
    application/vnd.oci.image.manifest.v1+json, \
    application/vnd.docker.distribution.manifest.v2+json";

const BRIDGE_NAME: &str = "cluster0";
const BRIDGE_CIDR: &str = "10.88.0.1/16";
const BRIDGE_GW: &str = "10.88.0.1";
const BRIDGE_SUBNET: &str = "10.88.0.0/16";
/// AWS-SDK-allowlisted link-local IP for `AWS_CONTAINER_CREDENTIALS_FULL_URI`.
const ECS_IAM_LINK_LOCAL_CIDR: &str = "169.254.170.2/32";

/// Zero-daemon Linux OCI container runtime backed directly by `runc` (or `crun`),
/// kernel `overlayfs`, and a lightweight Linux bridge (`cluster0`) + `veth` + `iptables`.
/// Eliminates `dockerd`, `containerd`, `docker-proxy`, and `podman` completely (0 MiB idle daemon RAM).
pub struct OciRuntime {
    root_dir: PathBuf,
    runc_bin: String,
    runc_root: PathBuf,
    http: reqwest::Client,
    pull_locks: Mutex<HashMap<String, std::sync::Arc<tokio::sync::Mutex<()>>>>,
    /// Cron containers whose `runc run` child this process is still waiting on.
    cron_waiters: std::sync::Arc<Mutex<HashSet<String>>>,
    alloc_state: Mutex<AllocState>,
    next_ip_octet: AtomicU16,
    next_host_port: AtomicU16,
}

#[derive(Default)]
struct AllocState {
    reserved_ips: HashSet<String>,
    reserved_ports: HashSet<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredImageConfig {
    #[serde(default)]
    entrypoint: Vec<String>,
    #[serde(default)]
    cmd: Vec<String>,
    #[serde(default)]
    env: Vec<String>,
    #[serde(default)]
    working_dir: String,
    #[serde(default)]
    user: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ContainerMeta {
    container_id: String,
    service_name: String,
    image: String,
    container_ip: String,
    bind_ip: String,
    container_port: Option<i32>,
    host_port: Option<i32>,
    netns: String,
    veth_host: String,
    cgroup_path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedImageRef {
    registry: String,
    repository: String,
    reference: String,
}

impl OciRuntime {
    pub fn new(root_dir: impl Into<PathBuf>, runc_bin: impl Into<String>) -> anyhow::Result<Self> {
        let root_dir = root_dir.into();
        for sub in ["blobs", "images", "containers"] {
            fs::create_dir_all(root_dir.join(sub))
                .with_context(|| format!("creating OCI runtime directory {sub}"))?;
        }
        let runc_root = PathBuf::from("/run/cluster-runc");
        let _ = fs::create_dir_all(&runc_root);

        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(300))
            .build()
            .context("building OCI HTTP client")?;

        // Pick a non-colliding starting IP offset from existing container metadata.
        let mut max_ip_idx: u16 = 1;
        if let Ok(entries) = fs::read_dir(root_dir.join("containers")) {
            for entry in entries.flatten() {
                if let Ok(raw) = fs::read_to_string(entry.path().join("meta.json"))
                    && let Ok(meta) = serde_json::from_str::<ContainerMeta>(&raw)
                    && let Some(idx) = ip_to_offset(&meta.container_ip)
                {
                    max_ip_idx = max_ip_idx.max(idx);
                }
            }
        }

        Ok(Self {
            root_dir,
            runc_bin: runc_bin.into(),
            runc_root,
            http,
            pull_locks: Mutex::new(HashMap::new()),
            cron_waiters: std::sync::Arc::new(Mutex::new(HashSet::new())),
            alloc_state: Mutex::new(AllocState::default()),
            next_ip_octet: AtomicU16::new(max_ip_idx.saturating_add(1)),
            next_host_port: AtomicU16::new(30000),
        })
    }

    /// Detects `crun` or `runc` on `PATH` / standard system paths.
    pub fn find_oci_binary() -> Option<String> {
        for candidate in [
            "crun",
            "/usr/bin/crun",
            "runc",
            "/usr/bin/runc",
            "/usr/sbin/runc",
            "/usr/local/bin/runc",
        ] {
            if std::process::Command::new(candidate)
                .arg("--version")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success())
            {
                return Some(candidate.to_string());
            }
        }
        None
    }

    fn image_key(image: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(image.as_bytes());
        hex_encode(&hasher.finalize()[..16])
    }

    fn image_dir(&self, key: &str) -> PathBuf {
        self.root_dir.join("images").join(key)
    }

    fn container_dir(&self, container_id: &str) -> PathBuf {
        self.root_dir.join("containers").join(container_id)
    }

    fn lock_for_image(&self, key: &str) -> std::sync::Arc<tokio::sync::Mutex<()>> {
        let mut map = self.pull_locks.lock().unwrap();
        map.entry(key.to_string())
            .or_insert_with(|| std::sync::Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    async fn registry_auth_header(
        &self,
        parsed: &ParsedImageRef,
    ) -> anyhow::Result<Option<String>> {
        if parsed.registry.contains(".dkr.ecr.") && parsed.registry.ends_with(".amazonaws.com") {
            let sdk_cfg = aws_config::load_from_env().await;
            let ecr = aws_sdk_ecr::Client::new(&sdk_cfg);
            let resp = ecr
                .get_authorization_token()
                .send()
                .await
                .context("fetching AWS ECR authorization token")?;
            let token_b64 = resp
                .authorization_data()
                .first()
                .and_then(|d| d.authorization_token())
                .ok_or_else(|| anyhow!("empty ECR authorization token"))?;
            return Ok(Some(format!("Basic {token_b64}")));
        }

        // Anonymous Bearer challenge for public registries (Docker Hub / GHCR).
        let probe_url = format!(
            "https://{}/v2/{}/manifests/{}",
            parsed.registry, parsed.repository, parsed.reference
        );
        let resp = self
            .http
            .head(&probe_url)
            .header("Accept", MANIFEST_ACCEPT)
            .send()
            .await?;
        if resp.status() != reqwest::StatusCode::UNAUTHORIZED {
            return Ok(None);
        }
        let Some(www) = resp
            .headers()
            .get(reqwest::header::WWW_AUTHENTICATE)
            .and_then(|v| v.to_str().ok())
        else {
            return Ok(None);
        };
        let Some(token_url) = parse_bearer_challenge(www) else {
            return Ok(None);
        };
        let token_resp: serde_json::Value = self
            .http
            .get(&token_url)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let token = token_resp
            .get("token")
            .or_else(|| token_resp.get("access_token"))
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("registry token response missing token field"))?;
        Ok(Some(format!("Bearer {token}")))
    }

    /// Fetches a manifest; when `expected_digest` is set (the reference or index entry
    /// pinned it), the raw bytes must hash to it.
    async fn fetch_manifest(
        &self,
        url: &str,
        auth: Option<&str>,
        expected_digest: Option<&str>,
    ) -> anyhow::Result<serde_json::Value> {
        let mut req = self
            .http
            .get(url)
            .header(reqwest::header::ACCEPT, MANIFEST_ACCEPT);
        if let Some(a) = auth {
            req = req.header(reqwest::header::AUTHORIZATION, a);
        }
        let body = req
            .send()
            .await
            .with_context(|| format!("GET {url}"))?
            .error_for_status()
            .with_context(|| format!("HTTP error fetching {url}"))?
            .bytes()
            .await
            .with_context(|| format!("reading {url}"))?;
        if let Some(expected) = expected_digest {
            verify_sha256(&body, expected).with_context(|| format!("verifying manifest {url}"))?;
        }
        serde_json::from_slice(&body).with_context(|| format!("parsing JSON from {url}"))
    }

    async fn download_blob_cached(
        &self,
        parsed: &ParsedImageRef,
        auth: Option<&str>,
        digest: &str,
    ) -> anyhow::Result<PathBuf> {
        // Digests become registry URL segments and local blob file names.
        validate_digest(digest)?;
        let clean_digest = digest.replace(':', "_");
        let blob_path = self.root_dir.join("blobs").join(&clean_digest);
        if blob_path.exists() {
            // Mark the cached blob as recently used so image GC leaves it alone mid-pull.
            let _ = OpenOptions::new()
                .append(true)
                .open(&blob_path)
                .and_then(|f| f.set_modified(std::time::SystemTime::now()));
            return Ok(blob_path);
        }

        let url = format!(
            "https://{}/v2/{}/blobs/{}",
            parsed.registry, parsed.repository, digest
        );
        let mut req = self.http.get(&url);
        if let Some(a) = auth {
            req = req.header(reqwest::header::AUTHORIZATION, a);
        }
        let resp = req
            .send()
            .await
            .with_context(|| format!("GET blob {digest}"))?
            .error_for_status()
            .with_context(|| format!("HTTP error fetching blob {digest}"))?;

        let tmp = self
            .root_dir
            .join("blobs")
            .join(format!("{clean_digest}.{}.tmp", uuid::Uuid::new_v4()));
        let mut file = tokio::fs::File::create(&tmp).await?;
        let mut stream = resp.bytes_stream();
        let mut hasher = Sha256::new();
        let written: anyhow::Result<()> = async {
            while let Some(chunk) = stream.next().await {
                let data = chunk?;
                hasher.update(&data);
                file.write_all(&data).await?;
            }
            file.flush().await?;
            Ok(())
        }
        .await;
        drop(file);
        // Blobs are cached forever by digest, so a truncated or corrupted download would
        // break every later start of this image. Verify before caching.
        let verified = written.and_then(|()| {
            let actual = format!("sha256:{}", hex_encode(&hasher.finalize()));
            if actual != digest {
                Err(anyhow!("blob {digest} failed verification (got {actual})"))
            } else {
                Ok(())
            }
        });
        if let Err(err) = verified {
            let _ = fs::remove_file(&tmp);
            return Err(err);
        }
        fs::rename(&tmp, &blob_path)?;
        Ok(blob_path)
    }

    async fn ensure_image_unpacked(
        &self,
        image: &str,
    ) -> anyhow::Result<(PathBuf, StoredImageConfig)> {
        let key = Self::image_key(image);
        let lock = self.lock_for_image(&key);
        let _guard = lock.lock().await;

        let dir = self.image_dir(&key);
        let rootfs = dir.join("rootfs");
        let cfg_path = dir.join("config.json");
        if rootfs.exists() && cfg_path.exists() {
            let cfg: StoredImageConfig = serde_json::from_str(&fs::read_to_string(&cfg_path)?)?;
            return Ok((rootfs, cfg));
        }

        let parsed = parse_image_ref(image)?;
        // Tags cannot contain ':', so a ':' in the reference means the image pins a digest.
        let pinned_digest = if parsed.reference.contains(':') {
            validate_digest(&parsed.reference)?;
            Some(parsed.reference.as_str())
        } else {
            None
        };
        let auth = self.registry_auth_header(&parsed).await?;

        let manifest_url = format!(
            "https://{}/v2/{}/manifests/{}",
            parsed.registry, parsed.repository, parsed.reference
        );
        let mut manifest = self
            .fetch_manifest(&manifest_url, auth.as_deref(), pinned_digest)
            .await?;

        // Resolve multi-arch OCI Index / Docker Manifest List to host architecture.
        if let Some(manifests) = manifest.get("manifests").and_then(|m| m.as_array()) {
            let target_arch = host_oci_arch();
            let chosen = manifests
                .iter()
                .find(|m| {
                    let p = m.get("platform");
                    p.and_then(|x| x.get("os")).and_then(|v| v.as_str()) == Some("linux")
                        && p.and_then(|x| x.get("architecture"))
                            .and_then(|v| v.as_str())
                            == Some(target_arch)
                })
                .and_then(|m| m.get("digest"))
                .and_then(|v| v.as_str())
                .ok_or_else(|| {
                    anyhow!("no linux/{target_arch} manifest found in image index for {image}")
                })?;
            validate_digest(chosen)?;
            let sub_url = format!(
                "https://{}/v2/{}/manifests/{}",
                parsed.registry, parsed.repository, chosen
            );
            manifest = self
                .fetch_manifest(&sub_url, auth.as_deref(), Some(chosen))
                .await?;
        }

        let config_digest = manifest
            .pointer("/config/digest")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("image manifest missing config.digest for {image}"))?;
        let config_blob = self
            .download_blob_cached(&parsed, auth.as_deref(), config_digest)
            .await?;
        let config_json: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&config_blob)?)?;
        let img_cfg = parse_image_config(&config_json);

        let layers = manifest
            .get("layers")
            .and_then(|l| l.as_array())
            .ok_or_else(|| anyhow!("image manifest missing layers for {image}"))?;

        let mut layer_paths = Vec::with_capacity(layers.len());
        for layer in layers {
            let digest = layer
                .get("digest")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow!("layer missing digest in {image}"))?;
            let path = self
                .download_blob_cached(&parsed, auth.as_deref(), digest)
                .await?;
            layer_paths.push(path);
        }

        // Assemble layers sequentially into a cached read-only base rootfs on a blocking thread.
        let staging = self
            .root_dir
            .join("images")
            .join(format!("{key}.{}.staging", uuid::Uuid::new_v4()));
        let staging_rootfs = staging.join("rootfs");
        fs::create_dir_all(&staging_rootfs)?;
        let staging_rootfs_clone = staging_rootfs.clone();
        let applied = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            for blob in layer_paths {
                apply_oci_layer(&blob, &staging_rootfs_clone)
                    .with_context(|| format!("applying OCI layer {}", blob.display()))?;
            }
            Ok(())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(|r| r);
        if let Err(err) = applied {
            let _ = tokio::fs::remove_dir_all(&staging).await;
            return Err(err);
        }

        fs::write(
            staging.join("config.json"),
            serde_json::to_vec_pretty(&img_cfg)?,
        )?;
        fs::write(staging.join("image.ref"), image.as_bytes())?;
        // Blob digests this image was built from, so image GC can drop unreferenced blobs.
        let mut blobs: Vec<&str> = vec![config_digest];
        blobs.extend(
            layers
                .iter()
                .filter_map(|l| l.get("digest").and_then(|v| v.as_str())),
        );
        fs::write(staging.join("blobs.json"), serde_json::to_vec(&blobs)?)?;
        if dir.exists() {
            let _ = fs::remove_dir_all(&dir);
        }
        fs::rename(&staging, &dir)?;
        info!(image, key, "unpacked OCI image rootfs");
        Ok((rootfs, img_cfg))
    }

    async fn ensure_bridge(&self) -> anyhow::Result<()> {
        // Create bridge `cluster0` (10.88.0.1/16) idempotently.
        let exists = Command::new("ip")
            .args(["link", "show", BRIDGE_NAME])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await
            .is_ok_and(|s| s.success());
        if !exists {
            run_cmd(
                "ip",
                &["link", "add", "name", BRIDGE_NAME, "type", "bridge"],
            )
            .await?;
        }
        // Always (re)apply the gateway address: a crash between `link add` and the address
        // assignment would otherwise leave an existing bridge without one forever.
        run_cmd("ip", &["addr", "replace", BRIDGE_CIDR, "dev", BRIDGE_NAME]).await?;
        // A bridge without an explicitly set MAC adopts the lowest MAC among its ports, so
        // adding or removing a container's veth can change the gateway's MAC. Containers
        // keep the old MAC cached and their replies vanish until ARP expires (~30s of
        // connect timeouts on every deploy). Pin the bridge's current MAC (address type 3
        // = set by userspace), which keeps running containers' ARP entries valid.
        let sys = Path::new("/sys/class/net").join(BRIDGE_NAME);
        let assign_type = fs::read_to_string(sys.join("addr_assign_type")).unwrap_or_default();
        if assign_type.trim() != "3"
            && let Ok(mac) = fs::read_to_string(sys.join("address"))
        {
            run_cmd(
                "ip",
                &["link", "set", "dev", BRIDGE_NAME, "address", mac.trim()],
            )
            .await?;
        }
        // Always ensure the AWS-SDK-allowlisted ECS credential IP is present on `cluster0`
        // so containers reach the node's LocalIamBroker over plain HTTP link-local.
        let _ = Command::new("ip")
            .args([
                "addr",
                "replace",
                ECS_IAM_LINK_LOCAL_CIDR,
                "dev",
                BRIDGE_NAME,
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        run_cmd("ip", &["link", "set", BRIDGE_NAME, "up"]).await?;
        let _ = fs::write("/proc/sys/net/ipv4/ip_forward", b"1\n");
        let _ = fs::write("/proc/sys/net/ipv4/conf/all/route_localnet", b"1\n");

        // Ensure outbound internet NAT and FORWARD acceptance (critical if Docker previously set FORWARD=DROP).
        ensure_iptables(&[
            "-t",
            "nat",
            "-A",
            "POSTROUTING",
            "-s",
            BRIDGE_SUBNET,
            "!",
            "-o",
            BRIDGE_NAME,
            "-j",
            "MASQUERADE",
        ])
        .await?;
        ensure_iptables(&[
            "-t",
            "nat",
            "-A",
            "POSTROUTING",
            "-s",
            BRIDGE_SUBNET,
            "-d",
            BRIDGE_SUBNET,
            "-j",
            "MASQUERADE",
        ])
        .await?;
        // Defense-in-depth isolation for containers on `cluster0`:
        // 1) Block containers from reaching the host's admin HTTP/WS API (port 9443).
        // 2) Block containers from reaching EC2 IMDS (169.254.169.254); containers that
        //    need AWS credentials use the per-container scoped ECS broker at 169.254.170.2:9444.
        ensure_iptables(&[
            "-I",
            "INPUT",
            "-i",
            BRIDGE_NAME,
            "-p",
            "tcp",
            "--dport",
            "9443",
            "-j",
            "DROP",
        ])
        .await?;
        ensure_iptables(&[
            "-I",
            "FORWARD",
            "-i",
            BRIDGE_NAME,
            "-d",
            "169.254.169.254/32",
            "-j",
            "DROP",
        ])
        .await?;
        ensure_iptables(&["-A", "FORWARD", "-i", BRIDGE_NAME, "-j", "ACCEPT"]).await?;
        ensure_iptables(&["-A", "FORWARD", "-o", BRIDGE_NAME, "-j", "ACCEPT"]).await?;
        Ok(())
    }

    fn allocate_ip_and_port(
        &self,
        bind_ip: &str,
        needs_port: bool,
    ) -> anyhow::Result<(String, Option<i32>)> {
        let mut alloc = self.alloc_state.lock().unwrap();
        let mut used_ips: HashSet<String> = alloc.reserved_ips.clone();
        let mut used_ports: HashSet<i32> = alloc.reserved_ports.clone();
        if let Ok(entries) = fs::read_dir(self.root_dir.join("containers")) {
            for entry in entries.flatten() {
                if let Ok(raw) = fs::read_to_string(entry.path().join("meta.json"))
                    && let Ok(meta) = serde_json::from_str::<ContainerMeta>(&raw)
                {
                    used_ips.insert(meta.container_ip);
                    if let Some(p) = meta.host_port {
                        used_ports.insert(p);
                    }
                }
            }
        }

        let mut chosen_ip = None;
        for _ in 0..60_000 {
            let mut n = self.next_ip_octet.fetch_add(1, Ordering::Relaxed);
            if !(2..=65_000).contains(&n) {
                self.next_ip_octet.store(2, Ordering::Relaxed);
                n = 2;
            }
            let ip = format!("10.88.{}.{}", (n / 254), (n % 254) + 1);
            if ip != BRIDGE_GW && !used_ips.contains(&ip) {
                chosen_ip = Some(ip);
                break;
            }
        }
        let container_ip =
            chosen_ip.ok_or_else(|| anyhow!("no free container IP in 10.88.0.0/16"))?;

        let host_port = if needs_port {
            let ip: IpAddr = bind_ip.parse().unwrap_or(IpAddr::from([0, 0, 0, 0]));
            let mut chosen_port = None;
            for _ in 0..10_000 {
                let mut p = self.next_host_port.fetch_add(1, Ordering::Relaxed);
                if !(30000..=39999).contains(&p) {
                    self.next_host_port.store(30000, Ordering::Relaxed);
                    p = 30000;
                }
                if used_ports.contains(&i32::from(p)) {
                    continue;
                }
                if TcpListener::bind((ip, p)).is_ok() {
                    chosen_port = Some(i32::from(p));
                    break;
                }
            }
            Some(
                chosen_port
                    .ok_or_else(|| anyhow!("no free ephemeral host port in 30000..=39999"))?,
            )
        } else {
            None
        };

        alloc.reserved_ips.insert(container_ip.clone());
        if let Some(p) = host_port {
            alloc.reserved_ports.insert(p);
        }
        Ok((container_ip, host_port))
    }

    fn release_reservation(&self, ip: &str, port: Option<i32>) {
        let mut alloc = self.alloc_state.lock().unwrap();
        alloc.reserved_ips.remove(ip);
        if let Some(p) = port {
            alloc.reserved_ports.remove(&p);
        }
    }

    async fn setup_container_network(
        &self,
        short_id: &str,
        container_ip: &str,
        bind_ip: &str,
        container_port: Option<i32>,
        host_port: Option<i32>,
    ) -> anyhow::Result<(String, String)> {
        self.ensure_bridge().await?;
        let netns = format!("cl-{short_id}");
        let veth_host = format!("vh{short_id}");
        let veth_peer = format!("vp{short_id}");

        let _ = Command::new("ip")
            .args(["netns", "delete", &netns])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        let _ = Command::new("ip")
            .args(["link", "delete", &veth_host])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;

        run_cmd("ip", &["netns", "add", &netns]).await?;
        run_cmd(
            "ip",
            &[
                "link", "add", &veth_host, "type", "veth", "peer", "name", &veth_peer,
            ],
        )
        .await?;
        run_cmd("ip", &["link", "set", &veth_host, "master", BRIDGE_NAME]).await?;
        run_cmd("ip", &["link", "set", &veth_host, "up"]).await?;
        run_cmd("ip", &["link", "set", &veth_peer, "netns", &netns]).await?;
        run_cmd(
            "ip",
            &["netns", "exec", &netns, "ip", "link", "set", "lo", "up"],
        )
        .await?;
        run_cmd(
            "ip",
            &[
                "netns", "exec", &netns, "ip", "link", "set", &veth_peer, "name", "eth0",
            ],
        )
        .await?;
        let ip_cidr = format!("{container_ip}/16");
        run_cmd(
            "ip",
            &[
                "netns", "exec", &netns, "ip", "addr", "add", &ip_cidr, "dev", "eth0",
            ],
        )
        .await?;
        run_cmd(
            "ip",
            &["netns", "exec", &netns, "ip", "link", "set", "eth0", "up"],
        )
        .await?;
        run_cmd(
            "ip",
            &[
                "netns", "exec", &netns, "ip", "route", "add", "default", "via", BRIDGE_GW,
            ],
        )
        .await?;

        if let (Some(cport), Some(hport)) = (container_port, host_port) {
            let hport_s = hport.to_string();
            let dest = format!("{container_ip}:{cport}");
            ensure_iptables(&[
                "-t",
                "nat",
                "-A",
                "PREROUTING",
                "-d",
                bind_ip,
                "-p",
                "tcp",
                "--dport",
                &hport_s,
                "-j",
                "DNAT",
                "--to-destination",
                &dest,
            ])
            .await?;
            ensure_iptables(&[
                "-t",
                "nat",
                "-A",
                "OUTPUT",
                "-d",
                bind_ip,
                "-p",
                "tcp",
                "--dport",
                &hport_s,
                "-j",
                "DNAT",
                "--to-destination",
                &dest,
            ])
            .await?;
        }

        Ok((netns, veth_host))
    }

    async fn teardown_container_network(&self, meta: &ContainerMeta) {
        if let (Some(cport), Some(hport)) = (meta.container_port, meta.host_port) {
            let hport_s = hport.to_string();
            let dest = format!("{}:{cport}", meta.container_ip);
            let _ = Command::new("iptables")
                .args([
                    "-t",
                    "nat",
                    "-D",
                    "PREROUTING",
                    "-d",
                    &meta.bind_ip,
                    "-p",
                    "tcp",
                    "--dport",
                    &hport_s,
                    "-j",
                    "DNAT",
                    "--to-destination",
                    &dest,
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
            let _ = Command::new("iptables")
                .args([
                    "-t",
                    "nat",
                    "-D",
                    "OUTPUT",
                    "-d",
                    &meta.bind_ip,
                    "-p",
                    "tcp",
                    "--dport",
                    &hport_s,
                    "-j",
                    "DNAT",
                    "--to-destination",
                    &dest,
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }
        let _ = Command::new("ip")
            .args(["link", "delete", &meta.veth_host])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        let _ = Command::new("ip")
            .args(["netns", "delete", &meta.netns])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
    }

    async fn runc_state(&self, container_id: &str) -> Option<serde_json::Value> {
        let out = Command::new(&self.runc_bin)
            .arg("--root")
            .arg(&self.runc_root)
            .args(["state", container_id])
            .output()
            .await
            .ok()?;
        if !out.status.success() {
            return None;
        }
        serde_json::from_slice(&out.stdout).ok()
    }

    /// Writes the bundle's hosts, resolv.conf, and OCI config, then starts it with
    /// `runc`. The caller removes everything with `stop_and_remove` if this fails.
    #[allow(clippy::too_many_arguments)]
    async fn launch_bundle(
        &self,
        spec: &ContainerSpec,
        dir: &Path,
        container_id: &str,
        container_ip: &str,
        cgroup_path: &str,
        netns: &str,
        process: serde_json::Value,
    ) -> anyhow::Result<()> {
        // Write `/etc/hosts` (with CoreDNS-free cluster.internal service mappings) and `/etc/resolv.conf`.
        let hosts_path = dir.join("hosts");
        let hosts_body = format_hosts_file(container_ip, container_id, &spec.extra_hosts);
        fs::write(&hosts_path, hosts_body)?;

        let resolv_path = dir.join("resolv.conf");
        write_resolv_conf(&resolv_path)?;

        let mut mounts = vec![
            serde_json::json!({ "destination": "/proc", "type": "proc", "source": "proc" }),
            serde_json::json!({
                "destination": "/dev", "type": "tmpfs", "source": "tmpfs",
                "options": ["nosuid", "strictatime", "mode=755", "size=65536k"]
            }),
            serde_json::json!({
                "destination": "/dev/pts", "type": "devpts", "source": "devpts",
                "options": ["nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620"]
            }),
            serde_json::json!({
                "destination": "/dev/shm", "type": "tmpfs", "source": "shm",
                "options": ["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"]
            }),
            serde_json::json!({
                "destination": "/sys", "type": "sysfs", "source": "sysfs",
                "options": ["nosuid", "noexec", "nodev", "ro"]
            }),
            serde_json::json!({
                "destination": "/etc/hosts", "type": "bind", "source": hosts_path,
                "options": ["rbind", "ro"]
            }),
            serde_json::json!({
                "destination": "/etc/resolv.conf", "type": "bind", "source": resolv_path,
                "options": ["rbind", "ro"]
            }),
        ];
        if let Some(scratch) = &spec.scratch_dir {
            fs::create_dir_all(scratch)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(scratch, fs::Permissions::from_mode(0o1777));
            }
            // Back `/tmp` and `/var/tmp/scratch` with the host EBS scratch dir so large
            // uploads (e.g. caper-api media processing) stream to disk instead of RAM.
            mounts.push(serde_json::json!({
                "destination": "/tmp",
                "type": "bind",
                "source": scratch,
                "options": ["rbind", "rw"]
            }));
            mounts.push(serde_json::json!({
                "destination": "/var/tmp/scratch",
                "type": "bind",
                "source": scratch,
                "options": ["rbind", "rw"]
            }));
        } else {
            mounts.push(serde_json::json!({
                "destination": "/tmp", "type": "tmpfs", "source": "tmpfs",
                "options": ["nosuid", "nodev", "mode=1777", "size=65536k"]
            }));
        }

        // Convert cgroups v2 CPU weight (1..=10000, default 100) to OCI cpu.shares (~1024 default).
        let cpu_shares = ((i64::from(spec.cpu_weight) * 1024) / 100).clamp(2, 262_144);
        let mem_limit = i64::from(spec.memory_mb) * 1024 * 1024;
        let netns_path = format!("/var/run/netns/{netns}");

        let oci_config = serde_json::json!({
            "ociVersion": "1.0.2",
            "process": process,
            "root": {
                "path": dir.join("merged"),
                "readonly": false
            },
            "hostname": container_id,
            "mounts": mounts,
            "linux": {
                "cgroupsPath": cgroup_path,
                "resources": {
                    "memory": { "limit": mem_limit },
                    "cpu": { "shares": cpu_shares }
                },
                "namespaces": [
                    { "type": "pid" },
                    { "type": "ipc" },
                    { "type": "uts" },
                    { "type": "mount" },
                    { "type": "cgroup" },
                    { "type": "network", "path": netns_path }
                ],
                "maskedPaths": [
                    "/proc/acpi", "/proc/kcore", "/proc/keys", "/proc/latency_stats",
                    "/proc/timer_list", "/proc/timer_stats", "/proc/sched_debug", "/sys/firmware"
                ],
                "readonlyPaths": [
                    "/proc/asound", "/proc/bus", "/proc/fs", "/proc/irq", "/proc/sys", "/proc/sysrq-trigger"
                ]
            }
        });
        {
            // The config embeds secret env values, so only root may read it.
            let config_bytes = serde_json::to_vec_pretty(&oci_config)?;
            let config_path = dir.join("config.json");
            #[cfg(unix)]
            {
                use std::io::Write;
                use std::os::unix::fs::OpenOptionsExt;
                let mut f = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .mode(0o600)
                    .open(&config_path)?;
                f.write_all(&config_bytes)?;
            }
            #[cfg(not(unix))]
            fs::write(&config_path, &config_bytes)?;
        }

        let log_path = dir.join("app.log");
        let log_out = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log_path)?;
        let log_err = log_out.try_clone()?;

        if spec.instance_id.starts_with("cron-") {
            // Oneshot cron containers run under a lightweight `runc run` child so we capture
            // their exact process exit code (0 = Succeeded, non-zero = Failed).
            let mut child = Command::new(&self.runc_bin)
                .arg("--root")
                .arg(&self.runc_root)
                .args(["run", "--bundle"])
                .arg(dir)
                .arg(container_id)
                .stdin(Stdio::null())
                .stdout(Stdio::from(log_out))
                .stderr(Stdio::from(log_err))
                .spawn()
                .with_context(|| format!("spawning {} run for {container_id}", self.runc_bin))?;
            let exit_file = dir.join("exit_code");
            // Until `exit_code` is written, `inspect_container` reports this container as
            // running even after runc has already deleted its state.
            self.cron_waiters
                .lock()
                .unwrap()
                .insert(container_id.to_string());
            let waiters = self.cron_waiters.clone();
            let waited_id = container_id.to_string();
            tokio::spawn(async move {
                let code = match child.wait().await {
                    Ok(status) => status.code().unwrap_or(1),
                    Err(_) => 1,
                };
                let _ = tokio::fs::write(&exit_file, code.to_string()).await;
                waiters.lock().unwrap().remove(&waited_id);
            });
            return Ok(());
        }

        // Long-lived service containers use `runc create` + `runc start` so the app process
        // inherits `app.log` directly and survives agent restarts with 0 MiB shim overhead.
        let create_status = Command::new(&self.runc_bin)
            .arg("--root")
            .arg(&self.runc_root)
            .args(["create", "--bundle"])
            .arg(dir)
            .arg(container_id)
            .stdin(Stdio::null())
            .stdout(Stdio::from(log_out))
            .stderr(Stdio::from(log_err))
            .status()
            .await
            .with_context(|| format!("running {} create for {container_id}", self.runc_bin))?;
        if !create_status.success() {
            let (log_tail, _) = read_log_tail(&log_path, 16 * 1024).unwrap_or_default();
            return Err(anyhow!(
                "{} create failed for {container_id} (status {create_status}): {log_tail}",
                self.runc_bin
            ));
        }

        let start_out = Command::new(&self.runc_bin)
            .arg("--root")
            .arg(&self.runc_root)
            .args(["start", container_id])
            .output()
            .await
            .with_context(|| format!("running {} start for {container_id}", self.runc_bin))?;
        if !start_out.status.success() {
            let stderr = String::from_utf8_lossy(&start_out.stderr);
            return Err(anyhow!(
                "{} start failed for {container_id}: {stderr}",
                self.runc_bin
            ));
        }
        Ok(())
    }

    /// Zero-fork fast path for `inspect_container`: reads runc's `state.json` directly
    /// and verifies the init PID in `/proc/<pid>/stat` (including start-time check to
    /// rule out PID reuse). Returns `true` only when the container is definitely running;
    /// callers fall back to `runc state` otherwise.
    fn is_running_fast(&self, container_id: &str) -> bool {
        let state_path = self.runc_root.join(container_id).join("state.json");
        let Ok(raw) = fs::read_to_string(&state_path) else {
            return false;
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
            return false;
        };
        let Some(pid) = val.get("init_process_pid").and_then(|v| v.as_i64()) else {
            return false;
        };
        if pid <= 0 {
            return false;
        }
        let expected_start = val.get("init_process_start").and_then(|v| {
            v.as_str()
                .map(str::to_string)
                .or_else(|| v.as_u64().map(|n| n.to_string()))
        });

        let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
            return false;
        };
        // Format: `<pid> (<comm>) <state> <ppid> ... <starttime (field 22)> ...`
        // Split after the last `)` so spaces/parens inside `comm` cannot confuse field indices.
        let Some((_, rest)) = stat.rsplit_once(") ") else {
            return false;
        };
        let mut fields = rest.split_ascii_whitespace();
        let Some(state) = fields.next() else {
            return false;
        };
        if matches!(state, "Z" | "X" | "x") {
            return false;
        }
        if let Some(exp) = expected_start {
            // Field 3 is `state` (index 0); field 22 is `starttime` (19 fields after `state`).
            if fields.nth(18) != Some(exp.as_str()) {
                return false;
            }
        }
        true
    }
}

fn format_hosts_file(container_ip: &str, container_id: &str, extra_hosts: &[String]) -> String {
    let mut body =
        format!("127.0.0.1\tlocalhost\n::1\tlocalhost\n{container_ip}\t{container_id}\n");
    for extra in extra_hosts {
        if let Some((name, ip)) = extra.split_once(':') {
            body.push_str(&format!("{ip}\t{name}\n"));
        }
    }
    body
}

/// Reads at most the final `max_bytes` from a log file without loading the entire file into RAM.
/// Returns `(tail_text, file_end_offset)`.
fn read_log_tail(path: &Path, max_bytes: u64) -> anyhow::Result<(String, u64)> {
    let mut file = File::open(path)?;
    let len = file.metadata()?.len();
    let truncated = len > max_bytes;
    let start = len.saturating_sub(max_bytes);
    if start > 0 {
        file.seek(SeekFrom::Start(start))?;
    }
    let mut buf = Vec::with_capacity((len - start) as usize);
    file.read_to_end(&mut buf)?;
    let end_pos = start + buf.len() as u64;
    let mut slice: &[u8] = &buf;
    if truncated && let Some(nl) = slice.iter().position(|&b| b == b'\n') {
        slice = &slice[nl + 1..];
    }
    Ok((String::from_utf8_lossy(slice).into_owned(), end_pos))
}

/// Returns the last `lines` lines of a container log (continuing into the rotated
/// `app.log.1` when `app.log` is shorter) and the end offset of `app.log`.
fn read_container_log_tail(log_path: &Path, lines: usize) -> anyhow::Result<(Vec<String>, u64)> {
    // Bound reads so long-lived chatty containers never OOM the agent.
    let max_bytes = (lines as u64)
        .saturating_mul(1024)
        .clamp(64 * 1024, 512 * 1024);
    let (content, end_pos) = read_log_tail(log_path, max_bytes)?;
    let mut out: Vec<String> = content.lines().map(str::to_string).collect();
    if out.len() < lines
        && let Ok((older, _)) = read_log_tail(&log_path.with_file_name("app.log.1"), max_bytes)
    {
        let mut combined: Vec<String> = older.lines().map(str::to_string).collect();
        combined.append(&mut out);
        out = combined;
    }
    let start = out.len().saturating_sub(lines);
    Ok((out.split_off(start), end_pos))
}

#[async_trait]
impl ContainerRuntime for OciRuntime {
    async fn pull_image(&self, image: &str) -> anyhow::Result<()> {
        let _ = self.ensure_image_unpacked(image).await?;
        Ok(())
    }

    async fn start_container(&self, spec: &ContainerSpec) -> anyhow::Result<StartedContainer> {
        let (base_rootfs, img_cfg) = self.ensure_image_unpacked(&spec.image).await?;

        let short_id: String = spec
            .instance_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric())
            .rev()
            .take(8)
            .collect::<String>()
            .chars()
            .rev()
            .collect();
        let short_id = if short_id.len() < 4 {
            uuid::Uuid::new_v4().simple().to_string()[..8].to_string()
        } else {
            short_id.to_ascii_lowercase()
        };
        // Build final argv: Entrypoint + (override command if given, else image Cmd).
        let mut args = img_cfg.entrypoint.clone();
        if !spec.command.is_empty() {
            args.extend(spec.command.clone());
        } else {
            args.extend(img_cfg.cmd.clone());
        }
        if args.is_empty() {
            return Err(anyhow!(
                "image '{}' has no entrypoint/cmd and no command override",
                spec.image
            ));
        }

        // Merge image env with service env overrides (service env wins).
        let mut env_map: BTreeMap<String, String> = BTreeMap::new();
        env_map.insert(
            "PATH".into(),
            "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".into(),
        );
        for entry in &img_cfg.env {
            if let Some((k, v)) = entry.split_once('=') {
                env_map.insert(k.to_string(), v.to_string());
            }
        }
        for (k, v) in &spec.env {
            env_map.insert(k.clone(), v.clone());
        }
        let env_vec: Vec<String> = env_map
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();

        let (uid, gid) = resolve_user_ids(&base_rootfs, &img_cfg.user)
            .with_context(|| format!("resolving USER of image '{}'", spec.image))?;
        let cwd = if img_cfg.working_dir.trim().is_empty() {
            "/".to_string()
        } else {
            img_cfg.working_dir.clone()
        };
        let process = serde_json::json!({
            "terminal": false,
            "user": { "uid": uid, "gid": gid },
            "args": args,
            "env": env_vec,
            "cwd": cwd,
            "capabilities": {
                "bounding": ["CAP_NET_BIND_SERVICE"],
                "effective": ["CAP_NET_BIND_SERVICE"],
                "permitted": ["CAP_NET_BIND_SERVICE"],
                // Inheritable + ambient so a non-root image USER keeps the capability
                // across exec and can bind ports below 1024.
                "inheritable": ["CAP_NET_BIND_SERVICE"],
                "ambient": ["CAP_NET_BIND_SERVICE"]
            },
            "noNewPrivileges": true
        });

        let container_id = format!("cluster-{}", spec.instance_id);
        let dir = self.container_dir(&container_id);
        let upper = dir.join("upper");
        let work = dir.join("work");
        let merged = dir.join("merged");
        let mounted = async {
            fs::create_dir_all(&upper)?;
            fs::create_dir_all(&work)?;
            fs::create_dir_all(&merged)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = fs::set_permissions(&dir, fs::Permissions::from_mode(0o700));
            }

            // Mount instant copy-on-write overlayfs over the shared read-only base rootfs.
            let mount_opts = format!(
                "lowerdir={},upperdir={},workdir={}",
                base_rootfs.display(),
                upper.display(),
                work.display()
            );
            run_cmd(
                "mount",
                &[
                    "-t",
                    "overlay",
                    "overlay",
                    "-o",
                    &mount_opts,
                    &merged.to_string_lossy(),
                ],
            )
            .await
        }
        .await;
        if let Err(err) = mounted {
            let _ = fs::remove_dir_all(&dir);
            return Err(err);
        }

        let (container_ip, host_port) =
            match self.allocate_ip_and_port(&spec.bind_ip, spec.container_port.is_some()) {
                Ok(pair) => pair,
                Err(err) => {
                    let _ = Command::new("umount")
                        .args(["-l", &merged.to_string_lossy()])
                        .status()
                        .await;
                    let _ = fs::remove_dir_all(&dir);
                    return Err(err);
                }
            };
        let (netns, veth_host) = match self
            .setup_container_network(
                &short_id,
                &container_ip,
                &spec.bind_ip,
                spec.container_port,
                host_port,
            )
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                self.release_reservation(&container_ip, host_port);
                // Removes any half-created veth/netns/DNAT rules, the mount, and the bundle.
                let partial = ContainerMeta {
                    container_id: container_id.clone(),
                    service_name: spec.service_name.clone(),
                    image: spec.image.clone(),
                    container_ip: container_ip.clone(),
                    bind_ip: spec.bind_ip.clone(),
                    container_port: spec.container_port,
                    host_port,
                    netns: format!("cl-{short_id}"),
                    veth_host: format!("vh{short_id}"),
                    cgroup_path: String::new(),
                };
                self.teardown_container_network(&partial).await;
                let _ = Command::new("umount")
                    .args(["-l", &merged.to_string_lossy()])
                    .status()
                    .await;
                let _ = fs::remove_dir_all(&dir);
                return Err(err);
            }
        };

        // Record the container's network and mount before anything else can fail, so
        // `stop_and_remove` can undo all of it from here on.
        let cgroup_path = format!("/cluster/{container_id}");
        let meta = ContainerMeta {
            container_id: container_id.clone(),
            service_name: spec.service_name.clone(),
            image: spec.image.clone(),
            container_ip: container_ip.clone(),
            bind_ip: spec.bind_ip.clone(),
            container_port: spec.container_port,
            host_port,
            netns: netns.clone(),
            veth_host,
            cgroup_path: cgroup_path.clone(),
        };
        let meta_written = serde_json::to_vec_pretty(&meta)
            .map_err(anyhow::Error::from)
            .and_then(|bytes| Ok(fs::write(dir.join("meta.json"), bytes)?));
        self.release_reservation(&container_ip, host_port);
        if let Err(err) = meta_written {
            self.teardown_container_network(&meta).await;
            let _ = Command::new("umount")
                .args(["-l", &merged.to_string_lossy()])
                .status()
                .await;
            let _ = fs::remove_dir_all(&dir);
            return Err(err);
        }
        if let Err(err) = self
            .launch_bundle(
                spec,
                &dir,
                &container_id,
                &container_ip,
                &cgroup_path,
                &netns,
                process,
            )
            .await
        {
            let _ = self.stop_and_remove(&container_id, 1).await;
            return Err(err);
        }

        info!(
            container_id,
            service = %spec.service_name,
            ip = %meta.container_ip,
            ?host_port,
            runtime = %self.runc_bin,
            "started container (daemonless OCI)"
        );
        Ok(StartedContainer {
            container_id,
            host_port,
        })
    }

    async fn inspect_container(&self, container_id: &str) -> anyhow::Result<ContainerInspect> {
        let dir = self.container_dir(container_id);
        let meta: Option<ContainerMeta> = fs::read_to_string(dir.join("meta.json"))
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok());
        let host_port = meta.as_ref().and_then(|m| m.host_port);

        // Fast path: read runc's `state.json` + `/proc/<pid>/stat` with zero subprocess forks.
        // Fall back to `runc state` only when the container isn't obviously alive.
        let mut running = if self.is_running_fast(container_id) {
            true
        } else {
            let state = self.runc_state(container_id).await;
            state
                .as_ref()
                .and_then(|s| s.get("status"))
                .and_then(|v| v.as_str())
                == Some("running")
        };
        let exit_file = dir.join("exit_code");
        // A cron container's `runc run` child may have exited while our waiter has not yet
        // recorded its exit code; report it as still running until the code is on disk.
        if !running
            && self.cron_waiters.lock().unwrap().contains(container_id)
            && dir.exists()
            && !exit_file.exists()
        {
            running = true;
        }

        let mut oom_killed = false;
        if !running && let Some(m) = &meta {
            let events_path = format!("/sys/fs/cgroup{}/memory.events", m.cgroup_path);
            if let Ok(events) = fs::read_to_string(&events_path) {
                for line in events.lines() {
                    if let Some(val) = line.strip_prefix("oom_kill ")
                        && val.trim().parse::<u64>().unwrap_or(0) > 0
                    {
                        oom_killed = true;
                    }
                }
            }
        }

        // Only cron containers record an exit code; others report `None` rather than a guess.
        let exit_code = if running {
            None
        } else {
            fs::read_to_string(&exit_file)
                .ok()
                .and_then(|s| s.trim().parse::<i32>().ok())
        };

        Ok(ContainerInspect {
            running,
            oom_killed,
            exit_code,
            host_port,
        })
    }

    async fn container_stats(&self, container_id: &str) -> Option<ContainerStats> {
        let meta: ContainerMeta = serde_json::from_str(
            &fs::read_to_string(self.container_dir(container_id).join("meta.json")).ok()?,
        )
        .ok()?;
        crate::stats::read_cgroup_stats(Path::new("/sys/fs/cgroup"), &meta.cgroup_path)
    }

    async fn stop_and_remove(&self, container_id: &str, grace_seconds: i64) -> anyhow::Result<()> {
        let _ = Command::new(&self.runc_bin)
            .arg("--root")
            .arg(&self.runc_root)
            .args(["kill", container_id, "SIGTERM"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;

        let deadline = tokio::time::Instant::now()
            + std::time::Duration::from_secs(grace_seconds.max(1) as u64);
        while tokio::time::Instant::now() < deadline {
            // Zero-fork check first; only ask `runc state` when the fast path is unsure.
            if self.is_running_fast(container_id) {
                tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                continue;
            }
            match self.runc_state(container_id).await {
                Some(s) if s.get("status").and_then(|v| v.as_str()) == Some("running") => {
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
                _ => break,
            }
        }

        let _ = Command::new(&self.runc_bin)
            .arg("--root")
            .arg(&self.runc_root)
            .args(["kill", container_id, "SIGKILL"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;
        let _ = Command::new(&self.runc_bin)
            .arg("--root")
            .arg(&self.runc_root)
            .args(["delete", "--force", container_id])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await;

        let dir = self.container_dir(container_id);
        if let Ok(raw) = fs::read_to_string(dir.join("meta.json"))
            && let Ok(meta) = serde_json::from_str::<ContainerMeta>(&raw)
        {
            self.teardown_container_network(&meta).await;
        }
        let merged = dir.join("merged");
        if merged.exists() {
            let _ = Command::new("umount")
                .args(["-l", &merged.to_string_lossy()])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .await;
        }
        let _ = fs::remove_dir_all(&dir);
        debug!(container_id, "stopped and removed OCI container");
        Ok(())
    }

    async fn tail_logs(&self, container_id: &str, lines: usize) -> anyhow::Result<String> {
        let log_path = self.container_dir(container_id).join("app.log");
        if !log_path.exists() {
            return Ok(String::new());
        }
        let (tail, _) =
            tokio::task::spawn_blocking(move || read_container_log_tail(&log_path, lines))
                .await??;
        Ok(tail.join("\n"))
    }

    async fn stream_logs(
        &self,
        container_id: &str,
        tail: usize,
        follow: bool,
    ) -> anyhow::Result<LogStream> {
        let log_path = self.container_dir(container_id).join("app.log");
        let (tx, rx) = tokio::sync::mpsc::channel::<anyhow::Result<Bytes>>(64);
        tokio::spawn(async move {
            let path_clone = log_path.clone();
            let Ok(Ok((lines, mut pos))) =
                tokio::task::spawn_blocking(move || read_container_log_tail(&path_clone, tail))
                    .await
            else {
                return;
            };
            if !lines.is_empty() {
                let initial = format!("{}\n", lines.join("\n"));
                if tx.send(Ok(Bytes::from(initial))).await.is_err() {
                    return;
                }
            }
            if !follow {
                return;
            }
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                // The reader closed the tab or CLI: stop polling a quiet log forever.
                if tx.is_closed() {
                    return;
                }
                let Ok(mut f) = tokio::fs::File::open(&log_path).await else {
                    break;
                };
                // The log was rotated (truncated); continue from its new start.
                if f.metadata().await.is_ok_and(|m| m.len() < pos) {
                    pos = 0;
                }
                if f.seek(SeekFrom::Start(pos)).await.is_err() {
                    break;
                }
                let mut reader = BufReader::new(f);
                // Raw bytes: `read_line` fails on non-UTF-8 output without advancing `pos`,
                // which would stall the follower on that line forever.
                let mut line = Vec::new();
                while let Ok(n) = reader.read_until(b'\n', &mut line).await {
                    if n == 0 {
                        break;
                    }
                    pos += n as u64;
                    if tx
                        .send(Ok(Bytes::from(std::mem::take(&mut line))))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
        });
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        Ok(Box::pin(stream))
    }

    async fn exec_interactive(
        &self,
        container_id: &str,
        cmd: Vec<String>,
        _tty: bool,
    ) -> anyhow::Result<ExecStreams> {
        let mut command = Command::new(&self.runc_bin);
        command
            .arg("--root")
            .arg(&self.runc_root)
            .args(["exec", "-i", container_id])
            .args(if cmd.is_empty() {
                vec!["/bin/sh".to_string()]
            } else {
                cmd
            })
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());

        let mut child = command.spawn().context("spawning runc exec")?;
        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("runc exec missing stdin"))?;
        let mut stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("runc exec missing stdout"))?;
        let mut stderr = child
            .stderr
            .take()
            .ok_or_else(|| anyhow!("runc exec missing stderr"))?;

        let (mut writer, reader) = tokio::io::duplex(64 * 1024);
        let (tx, mut rx) = tokio::sync::mpsc::channel::<Vec<u8>>(64);
        let tx_err = tx.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            while let Ok(n) = stdout.read(&mut buf).await {
                if n == 0 || tx.send(buf[..n].to_vec()).await.is_err() {
                    break;
                }
            }
        });
        tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            while let Ok(n) = stderr.read(&mut buf).await {
                if n == 0 || tx_err.send(buf[..n].to_vec()).await.is_err() {
                    break;
                }
            }
        });
        // Dropping the input (the admin session ended) fires `session_closed`. A process
        // that ignores stdin EOF, such as `tail -f`, would otherwise run forever. `runc exec`
        // forwards SIGTERM to the process; SIGKILL would only kill runc itself.
        let (session_guard, session_closed) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            // Ends `true` when the session's output reader is gone, `false` once the process
            // closed its output. Owning `rx` drops it on exit so the readers never block.
            let pump = async move {
                while let Some(chunk) = rx.recv().await {
                    if writer.write_all(&chunk).await.is_err() {
                        return true;
                    }
                }
                false
            };
            let session_gone = tokio::select! {
                gone = pump => gone,
                _ = session_closed => true,
            };
            if session_gone {
                if let Some(pid) = child.id() {
                    let _ = Command::new("kill")
                        .args(["-TERM", &pid.to_string()])
                        .status()
                        .await;
                }
                if tokio::time::timeout(std::time::Duration::from_secs(5), child.wait())
                    .await
                    .is_err()
                {
                    let _ = child.kill().await;
                }
            }
            let _ = child.wait().await;
        });

        Ok(ExecStreams {
            output: Box::pin(reader),
            input: Box::pin(SessionInput {
                inner: Some(stdin),
                _guard: session_guard,
            }),
        })
    }

    async fn prune_unused_images(&self, keep_images: &HashSet<String>) -> anyhow::Result<usize> {
        let mut keep_keys: HashSet<String> =
            keep_images.iter().map(|i| Self::image_key(i)).collect();
        // Never remove the lower layer of a container that still exists, whatever its image.
        if let Ok(entries) = fs::read_dir(self.root_dir.join("containers")) {
            for entry in entries.flatten() {
                if let Ok(raw) = fs::read_to_string(entry.path().join("meta.json"))
                    && let Ok(meta) = serde_json::from_str::<ContainerMeta>(&raw)
                {
                    keep_keys.insert(Self::image_key(&meta.image));
                }
            }
        }
        let mut removed = 0usize;
        let mut kept_blobs: HashSet<String> = HashSet::new();
        let images_dir = self.root_dir.join("images");
        if let Ok(entries) = fs::read_dir(&images_dir) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                // `<key>.<uuid>.staging` is an unpack in progress; leave it unless abandoned.
                if name.contains('.') && !is_older_than(&entry.path(), STALE_PULL_AGE) {
                    continue;
                }
                if keep_keys.contains(&name) {
                    if let Ok(raw) = fs::read(entry.path().join("blobs.json"))
                        && let Ok(digests) = serde_json::from_slice::<Vec<String>>(&raw)
                    {
                        kept_blobs.extend(digests.into_iter().map(|d| d.replace(':', "_")));
                    }
                    continue;
                }
                if fs::remove_dir_all(entry.path()).is_ok() {
                    removed += 1;
                }
            }
        }
        // Layer blobs are only needed to unpack (or share layers with) a kept image. Recent
        // files may belong to a pull that has not written its `blobs.json` yet.
        if let Ok(entries) = fs::read_dir(self.root_dir.join("blobs")) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if !kept_blobs.contains(&name) && is_older_than(&entry.path(), STALE_PULL_AGE) {
                    let _ = fs::remove_file(entry.path());
                }
            }
        }
        Ok(removed)
    }

    async fn cleanup_orphans(&self, live_container_ids: &HashSet<String>) -> anyhow::Result<usize> {
        let mut candidates: HashSet<String> = HashSet::new();
        if let Ok(entries) = fs::read_dir(self.root_dir.join("containers")) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().to_string();
                if name.starts_with("cluster-") && !name.starts_with("cluster-cron-") {
                    candidates.insert(name);
                }
            }
        }
        if let Ok(out) = Command::new(&self.runc_bin)
            .arg("--root")
            .arg(&self.runc_root)
            .args(["list", "-q"])
            .output()
            .await
            && out.status.success()
        {
            for line in String::from_utf8_lossy(&out.stdout).lines() {
                let id = line.trim();
                if id.starts_with("cluster-") && !id.starts_with("cluster-cron-") {
                    candidates.insert(id.to_string());
                }
            }
        }

        let mut removed = 0usize;
        for cid in candidates {
            if live_container_ids.contains(&cid) {
                // `runc` hands the app `app.log` directly, so nothing else bounds its size.
                cap_log_file(&self.container_dir(&cid).join("app.log"), MAX_LOG_BYTES);
                continue;
            }
            if self.stop_and_remove(&cid, 1).await.is_ok() {
                removed += 1;
            }
        }
        Ok(removed)
    }

    fn internal_proxy_ip(&self) -> Option<&str> {
        Some(BRIDGE_GW)
    }

    async fn ensure_network_ready(&self) -> anyhow::Result<()> {
        self.ensure_bridge().await
    }

    async fn sync_hosts(&self, extra_hosts: &[String]) -> anyhow::Result<()> {
        let containers_dir = self.root_dir.join("containers");
        let Ok(entries) = fs::read_dir(&containers_dir) else {
            return Ok(());
        };
        for entry in entries.flatten() {
            let dir = entry.path();
            let meta_path = dir.join("meta.json");
            let hosts_path = dir.join("hosts");
            if !meta_path.exists() || !hosts_path.exists() {
                continue;
            }
            let Ok(raw) = fs::read_to_string(&meta_path) else {
                continue;
            };
            let Ok(meta) = serde_json::from_str::<ContainerMeta>(&raw) else {
                continue;
            };
            let body = format_hosts_file(&meta.container_ip, &meta.container_id, extra_hosts);
            // Write in-place (same inode) so the container's bind-mounted `/etc/hosts` updates
            // live. Overwrite first and trim afterwards so a concurrent lookup never sees an
            // empty file.
            if let Ok(mut f) = OpenOptions::new().write(true).open(&hosts_path) {
                use std::io::Write;
                if f.write_all(body.as_bytes()).is_ok() {
                    let _ = f.set_len(body.len() as u64);
                }
            }
        }
        Ok(())
    }
}

/// Unpacks and blob downloads younger than this are treated as in progress by image GC.
const STALE_PULL_AGE: std::time::Duration = std::time::Duration::from_secs(3600);
/// Size at which a container's `app.log` is rotated to `app.log.1`.
const MAX_LOG_BYTES: u64 = 64 * 1024 * 1024;

fn is_older_than(path: &Path, age: std::time::Duration) -> bool {
    fs::symlink_metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.elapsed().ok())
        .is_some_and(|elapsed| elapsed > age)
}

/// Copy-truncate rotation: keeps the newest part of the log in `<log>.1`, then truncates
/// the live file in place. The container opened it with `O_APPEND`, so its next write
/// lands at the new end of the file without restarting it.
fn cap_log_file(path: &Path, max_bytes: u64) {
    let Ok(len) = fs::metadata(path).map(|m| m.len()) else {
        return;
    };
    if len <= max_bytes {
        return;
    }
    if let Ok((tail, _)) = read_log_tail(path, max_bytes / 4) {
        let _ = fs::write(path.with_extension("log.1"), tail);
    }
    if let Ok(f) = OpenOptions::new().write(true).open(path) {
        let _ = f.set_len(0);
    }
}

async fn run_cmd(program: &str, args: &[&str]) -> anyhow::Result<()> {
    let out = Command::new(program)
        .args(args)
        .output()
        .await
        .with_context(|| format!("executing {program} {}", args.join(" ")))?;
    if !out.status.success() {
        return Err(anyhow!(
            "{program} {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    Ok(())
}

async fn ensure_iptables(add_args: &[&str]) -> anyhow::Result<()> {
    let check_args: Vec<&str> = add_args
        .iter()
        .map(|&a| if a == "-A" || a == "-I" { "-C" } else { a })
        .collect();
    let exists = Command::new("iptables")
        .args(&check_args)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await
        .is_ok_and(|s| s.success());
    if !exists {
        run_cmd("iptables", add_args).await?;
    }
    Ok(())
}

fn ip_to_offset(ip: &str) -> Option<u16> {
    let parts: Vec<u16> = ip.split('.').filter_map(|p| p.parse().ok()).collect();
    if parts.len() == 4 && parts[0] == 10 && parts[1] == 88 {
        Some(parts[2] * 254 + parts[3].saturating_sub(1))
    } else {
        None
    }
}

fn host_oci_arch() -> &'static str {
    match std::env::consts::ARCH {
        "aarch64" => "arm64",
        "x86_64" => "amd64",
        other => other,
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// Returns the hex part of a `sha256:<64 lowercase hex>` digest and rejects anything else,
/// since digests become registry URL segments and local blob file names.
fn validate_digest(digest: &str) -> anyhow::Result<&str> {
    digest
        .strip_prefix("sha256:")
        .filter(|hex| {
            hex.len() == 64 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
        .ok_or_else(|| anyhow!("unsupported or malformed digest {digest:?}"))
}

/// Fails unless `bytes` hash to the `sha256:` digest `expected`.
fn verify_sha256(bytes: &[u8], expected: &str) -> anyhow::Result<()> {
    let expected_hex = validate_digest(expected)?;
    let actual = hex_encode(&Sha256::digest(bytes));
    if actual != expected_hex {
        return Err(anyhow!(
            "content hashes to sha256:{actual}, expected {expected}"
        ));
    }
    Ok(())
}

fn parse_image_ref(image: &str) -> anyhow::Result<ParsedImageRef> {
    let trimmed = image.trim();
    let (without_digest, digest) = match trimmed.split_once('@') {
        Some((left, dig)) => (left, Some(dig.to_string())),
        None => (trimmed, None),
    };

    let (registry, rest) = match without_digest.split_once('/') {
        Some((first, tail))
            if first.contains('.') || first.contains(':') || first == "localhost" =>
        {
            (first.to_string(), tail.to_string())
        }
        _ => (
            "registry-1.docker.io".to_string(),
            if without_digest.contains('/') {
                without_digest.to_string()
            } else {
                format!("library/{without_digest}")
            },
        ),
    };

    let (repository, tag) = match rest.rsplit_once(':') {
        Some((repo, t)) if !t.contains('/') => (repo.to_string(), t.to_string()),
        _ => (rest, "latest".to_string()),
    };

    let reference = digest.unwrap_or(tag);
    Ok(ParsedImageRef {
        registry,
        repository,
        reference,
    })
}

fn parse_bearer_challenge(header: &str) -> Option<String> {
    let rest = header.strip_prefix("Bearer ")?.trim();
    let mut realm = None;
    let mut service = None;
    let mut scope = None;
    for part in rest.split(',') {
        let (k, v) = part.trim().split_once('=')?;
        let val = v.trim().trim_matches('"');
        match k.trim() {
            "realm" => realm = Some(val),
            "service" => service = Some(val),
            "scope" => scope = Some(val),
            _ => {}
        }
    }
    let mut url = realm?.to_string();
    let mut sep = if url.contains('?') { '&' } else { '?' };
    if let Some(s) = service {
        url.push_str(&format!("{sep}service={s}"));
        sep = '&';
    }
    if let Some(sc) = scope {
        url.push_str(&format!("{sep}scope={sc}"));
    }
    Some(url)
}

fn parse_image_config(doc: &serde_json::Value) -> StoredImageConfig {
    let cfg = doc.get("config").unwrap_or(doc);
    let vec_of = |key: &str| -> Vec<String> {
        cfg.get(key)
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|x| x.as_str().map(ToString::to_string))
                    .collect()
            })
            .unwrap_or_default()
    };
    StoredImageConfig {
        entrypoint: vec_of("Entrypoint"),
        cmd: vec_of("Cmd"),
        env: vec_of("Env"),
        working_dir: cfg
            .get("WorkingDir")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
        user: cfg
            .get("User")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string(),
    }
}

fn apply_oci_layer(blob_path: &Path, rootfs: &Path) -> anyhow::Result<()> {
    let mut f = File::open(blob_path)?;
    let mut magic = [0u8; 2];
    let n = f.read(&mut magic)?;
    f.seek(SeekFrom::Start(0))?;

    let is_gzip = n == 2 && magic == [0x1f, 0x8b];
    if is_gzip {
        let mut archive = tar::Archive::new(GzDecoder::new(f));
        extract_tar_with_whiteouts(&mut archive, rootfs)
    } else {
        let mut archive = tar::Archive::new(f);
        extract_tar_with_whiteouts(&mut archive, rootfs)
    }
}

fn extract_tar_with_whiteouts<R: Read>(
    archive: &mut tar::Archive<R>,
    rootfs: &Path,
) -> anyhow::Result<()> {
    archive.set_preserve_permissions(true);
    archive.set_preserve_ownerships(true);
    archive.set_overwrite(true);
    let root_canon = rootfs
        .canonicalize()
        .with_context(|| format!("canonicalizing {}", rootfs.display()))?;

    for entry in archive.entries()? {
        let mut entry = entry?;
        let entry_type = entry.header().entry_type();
        if matches!(
            entry_type,
            tar::EntryType::Char | tar::EntryType::Block | tar::EntryType::Fifo
        ) {
            continue;
        }
        let rel = entry.path()?.into_owned();
        let clean = sanitize_tar_path(&rel);
        if clean.as_os_str().is_empty() {
            continue;
        }
        // Every filesystem call below follows symlinks in intermediate components, so an
        // earlier entry such as `x -> /` must not redirect them onto the host.
        ensure_ancestors_inside(rootfs, &root_canon, &clean)?;
        if let Some(fname) = clean.file_name().and_then(|n| n.to_str()) {
            let parent = clean
                .parent()
                .map(|p| rootfs.join(p))
                .unwrap_or_else(|| rootfs.to_path_buf());
            if fname == ".wh..wh..opq" {
                if let Ok(children) = fs::read_dir(&parent) {
                    for child in children.flatten() {
                        let p = child.path();
                        if p.is_dir() && !p.is_symlink() {
                            let _ = fs::remove_dir_all(&p);
                        } else {
                            let _ = fs::remove_file(&p);
                        }
                    }
                }
                continue;
            }
            if let Some(target_name) = fname.strip_prefix(".wh.") {
                // `.wh..` / `.wh...` would name the parent or grandparent directory itself.
                if matches!(target_name, "" | "." | "..") {
                    return Err(anyhow!("invalid whiteout entry {}", clean.display()));
                }
                let victim = parent.join(target_name);
                if victim.is_dir() && !victim.is_symlink() {
                    let _ = fs::remove_dir_all(&victim);
                } else {
                    let _ = fs::remove_file(&victim);
                }
                continue;
            }
        }

        // `unpack_in` creates missing parents itself, validating each stays inside `rootfs`.
        let dest = rootfs.join(&clean);
        // Remove conflicting symlink/file before unpacking an updated file or dir.
        if let Ok(meta) = fs::symlink_metadata(&dest) {
            if entry_type == tar::EntryType::Directory {
                if !meta.is_dir() || meta.file_type().is_symlink() {
                    let _ = fs::remove_file(&dest);
                }
            } else if meta.is_dir() && !meta.file_type().is_symlink() {
                let _ = fs::remove_dir_all(&dest);
            } else {
                let _ = fs::remove_file(&dest);
            }
        }
        if let Err(err) = entry.unpack_in(rootfs) {
            warn!(path = %clean.display(), error = %err, "retrying tar entry unpack");
            let _ = fs::remove_file(&dest);
            entry.unpack_in(rootfs)?;
        }
    }
    Ok(())
}

/// Fails if any existing ancestor directory of `rel` (relative to `rootfs`) resolves through
/// a symlink to a location outside `root_canon`. The final component is not checked: callers
/// only `lstat`/unlink it and never follow it.
fn ensure_ancestors_inside(rootfs: &Path, root_canon: &Path, rel: &Path) -> anyhow::Result<()> {
    let Some(parent) = rel.parent() else {
        return Ok(());
    };
    let mut current = rootfs.to_path_buf();
    for comp in parent.components() {
        current.push(comp);
        match fs::symlink_metadata(&current) {
            // Non-symlinks inside an already-validated directory stay inside it.
            Ok(meta) if meta.file_type().is_symlink() => {
                let resolved = fs::canonicalize(&current).with_context(|| {
                    format!(
                        "layer path {} goes through a dangling symlink",
                        rel.display()
                    )
                })?;
                if !resolved.starts_with(root_canon) {
                    return Err(anyhow!(
                        "layer path {} escapes the image rootfs through a symlink",
                        rel.display()
                    ));
                }
            }
            Ok(_) => {}
            // Missing from here down; `unpack_in` creates the rest with its own checks.
            Err(_) => break,
        }
    }
    Ok(())
}

fn sanitize_tar_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        if let Component::Normal(part) = comp {
            out.push(part);
        }
    }
    out
}

fn resolve_user_ids(rootfs: &Path, user_spec: &str) -> anyhow::Result<(u32, u32)> {
    let trimmed = user_spec.trim();
    if trimmed.is_empty() {
        return Ok((0, 0));
    }
    let (u_part, g_part) = match trimmed.split_once(':') {
        Some((u, g)) => (u.trim(), Some(g.trim())),
        None => (trimmed, None),
    };
    let (uid, default_gid) = if let Ok(n) = u_part.parse::<u32>() {
        (n, n)
    } else {
        // Never fall back to root for a user the image does not define.
        lookup_passwd(rootfs, u_part)
            .ok_or_else(|| anyhow!("user '{u_part}' not found in the image's /etc/passwd"))?
    };
    let gid = match g_part {
        Some(g) if !g.is_empty() => g
            .parse::<u32>()
            .ok()
            .or_else(|| lookup_group(rootfs, g))
            .unwrap_or(default_gid),
        _ => default_gid,
    };
    Ok((uid, gid))
}

fn lookup_passwd(rootfs: &Path, user: &str) -> Option<(u32, u32)> {
    let raw = fs::read_to_string(rootfs.join("etc/passwd")).ok()?;
    for line in raw.lines() {
        let cols: Vec<&str> = line.split(':').collect();
        if cols.len() >= 4 && cols[0] == user {
            return Some((cols[2].parse().ok()?, cols[3].parse().ok()?));
        }
    }
    None
}

fn lookup_group(rootfs: &Path, group: &str) -> Option<u32> {
    let raw = fs::read_to_string(rootfs.join("etc/group")).ok()?;
    for line in raw.lines() {
        let cols: Vec<&str> = line.split(':').collect();
        if cols.len() >= 3 && cols[0] == group {
            return cols[2].parse().ok();
        }
    }
    None
}

fn write_resolv_conf(dest: &Path) -> anyhow::Result<()> {
    // On AL2023/systemd-resolved, `/etc/resolv.conf` points to 127.0.0.53 which is
    // unreachable inside a container netns. Prefer upstream systemd resolv.conf,
    // falling back to AWS VPC DNS (169.254.169.253) + Cloudflare 1.1.1.1.
    let candidates = ["/run/systemd/resolve/resolv.conf", "/etc/resolv.conf"];
    for src in candidates {
        if let Ok(raw) = fs::read_to_string(src) {
            let usable: Vec<&str> = raw
                .lines()
                .filter(|l| {
                    let t = l.trim();
                    !t.is_empty() && !t.contains("127.0.0.53") && !t.contains("127.0.0.1")
                })
                .collect();
            if usable
                .iter()
                .any(|l| l.trim_start().starts_with("nameserver "))
            {
                let mut body = usable.join("\n");
                body.push('\n');
                fs::write(dest, body)?;
                return Ok(());
            }
        }
    }
    fs::write(dest, "nameserver 169.254.169.253\nnameserver 1.1.1.1\n")?;
    Ok(())
}

/// Exec stdin that signals the exec's watcher task when dropped. Shutting it down
/// closes the process's stdin (EOF) while the session stays open for its output.
struct SessionInput {
    inner: Option<tokio::process::ChildStdin>,
    _guard: tokio::sync::oneshot::Sender<()>,
}

impl tokio::io::AsyncWrite for SessionInput {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        match self.inner.as_mut() {
            Some(stdin) => std::pin::Pin::new(stdin).poll_write(cx, buf),
            None => std::task::Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into())),
        }
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        match self.inner.as_mut() {
            Some(stdin) => std::pin::Pin::new(stdin).poll_flush(cx),
            None => std::task::Poll::Ready(Ok(())),
        }
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        self.inner = None;
        std::task::Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_ecr_digest_and_docker_hub_image_refs() {
        let ecr = parse_image_ref(
            "395451633568.dkr.ecr.us-east-1.amazonaws.com/production/captures:api-abc@sha256:8cfee",
        )
        .unwrap();
        assert_eq!(ecr.registry, "395451633568.dkr.ecr.us-east-1.amazonaws.com");
        assert_eq!(ecr.repository, "production/captures");
        assert_eq!(ecr.reference, "sha256:8cfee");

        let hub = parse_image_ref("alpine:3.20").unwrap();
        assert_eq!(hub.registry, "registry-1.docker.io");
        assert_eq!(hub.repository, "library/alpine");
        assert_eq!(hub.reference, "3.20");
    }

    #[test]
    fn resolves_numeric_and_named_users_from_rootfs() {
        let tmp = std::env::temp_dir().join(format!("oci-user-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(tmp.join("etc")).unwrap();
        fs::write(
            tmp.join("etc/passwd"),
            "node:x:1000:1000::/home/node:/bin/sh\n",
        )
        .unwrap();
        fs::write(tmp.join("etc/group"), "app:x:10001:\n").unwrap();

        assert_eq!(
            resolve_user_ids(&tmp, "10001:10001").unwrap(),
            (10001, 10001)
        );
        assert_eq!(resolve_user_ids(&tmp, "node").unwrap(), (1000, 1000));
        assert_eq!(resolve_user_ids(&tmp, "node:app").unwrap(), (1000, 10001));
        assert_eq!(resolve_user_ids(&tmp, "").unwrap(), (0, 0));
        assert!(resolve_user_ids(&tmp, "ghost").is_err());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn rejects_layers_that_write_through_symlinks_outside_rootfs() {
        let tmp = std::env::temp_dir().join(format!("oci-escape-test-{}", uuid::Uuid::new_v4()));
        let rootfs = tmp.join("rootfs");
        let outside = tmp.join("outside");
        fs::create_dir_all(&rootfs).unwrap();
        fs::create_dir_all(outside.join("sub")).unwrap();
        fs::write(outside.join("passwd"), b"host").unwrap();
        fs::write(outside.join("keep.txt"), b"keep").unwrap();
        // Own the entries as the test user so preserved ownership works without root.
        let (uid, gid) = {
            use std::os::unix::fs::MetadataExt;
            let meta = fs::metadata(&tmp).unwrap();
            (u64::from(meta.uid()), u64::from(meta.gid()))
        };

        let file_entry = |builder: &mut tar::Builder<File>, path: &str, data: &[u8]| {
            let mut hdr = tar::Header::new_gnu();
            hdr.set_size(data.len() as u64);
            hdr.set_mode(0o644);
            hdr.set_uid(uid);
            hdr.set_gid(gid);
            hdr.set_cksum();
            builder.append_data(&mut hdr, path, data).unwrap();
        };
        // Each layer first plants `x -> <outside>` and then operates through it.
        let cases: [(&str, &[u8]); 4] = [
            ("x/.wh..wh..opq", b""),
            ("x/.wh.keep.txt", b""),
            ("x/passwd", b"pwned"),
            ("x/sub/new.txt", b"pwned"),
        ];
        for (i, (path, data)) in cases.into_iter().enumerate() {
            let tar_path = tmp.join(format!("layer-{i}.tar"));
            {
                let mut builder = tar::Builder::new(File::create(&tar_path).unwrap());
                let mut hdr = tar::Header::new_gnu();
                hdr.set_entry_type(tar::EntryType::Symlink);
                hdr.set_size(0);
                hdr.set_mode(0o777);
                hdr.set_uid(uid);
                hdr.set_gid(gid);
                builder.append_link(&mut hdr, "x", &outside).unwrap();
                file_entry(&mut builder, path, data);
                builder.finish().unwrap();
            }
            let err = apply_oci_layer(&tar_path, &rootfs)
                .expect_err(&format!("layer writing {path} must be rejected"));
            assert!(
                format!("{err:#}").contains("escapes the image rootfs"),
                "{path}: {err:#}"
            );
            assert!(fs::symlink_metadata(rootfs.join("x")).is_ok());
            let _ = fs::remove_file(rootfs.join("x"));
        }

        assert_eq!(fs::read(outside.join("passwd")).unwrap(), b"host");
        assert_eq!(fs::read(outside.join("keep.txt")).unwrap(), b"keep");
        assert!(outside.join("sub").is_dir());
        assert!(!outside.join("sub/new.txt").exists());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn validates_digests_and_manifest_hashes() {
        let body = br#"{"schemaVersion":2}"#;
        let digest = format!("sha256:{}", hex_encode(&Sha256::digest(body)));
        assert_eq!(validate_digest(&digest).unwrap(), &digest[7..]);
        verify_sha256(body, &digest).unwrap();
        assert!(verify_sha256(b"tampered", &digest).is_err());

        for bad in [
            "sha256:8cfee",
            "sha256:../../../../etc/passwd",
            &digest.to_ascii_uppercase(),
            &format!("sha512:{}", &digest[7..]),
            &format!("{digest}0"),
            &digest[7..],
        ] {
            assert!(validate_digest(bad).is_err(), "{bad} must be rejected");
        }
    }

    #[test]
    fn applies_oci_whiteout_deletions() {
        let tmp = std::env::temp_dir().join(format!("oci-wh-test-{}", uuid::Uuid::new_v4()));
        let rootfs = tmp.join("rootfs");
        fs::create_dir_all(rootfs.join("app")).unwrap();
        fs::write(rootfs.join("app/old.txt"), b"old").unwrap();
        fs::write(rootfs.join("app/keep.txt"), b"keep").unwrap();

        let tar_path = tmp.join("layer.tar");
        {
            let mut builder = tar::Builder::new(File::create(&tar_path).unwrap());
            let mut hdr = tar::Header::new_gnu();
            hdr.set_size(0);
            hdr.set_mode(0o644);
            hdr.set_cksum();
            builder
                .append_data(&mut hdr, "app/.wh.old.txt", &[][..])
                .unwrap();
            builder.finish().unwrap();
        }
        apply_oci_layer(&tar_path, &rootfs).unwrap();
        assert!(!rootfs.join("app/old.txt").exists());
        assert!(rootfs.join("app/keep.txt").exists());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[tokio::test]
    async fn image_gc_keeps_live_and_in_progress_images_and_their_blobs() {
        let root = std::env::temp_dir().join(format!("oci-gc-test-{}", uuid::Uuid::new_v4()));
        let rt = OciRuntime::new(&root, "runc").unwrap();
        let old = std::time::SystemTime::now() - std::time::Duration::from_secs(7200);
        let age = |p: &Path| {
            File::options()
                .append(true)
                .open(p)
                .unwrap()
                .set_modified(old)
                .unwrap();
        };

        let image_dir = |image: &str, blobs: &[&str]| {
            let dir = root.join("images").join(OciRuntime::image_key(image));
            fs::create_dir_all(dir.join("rootfs")).unwrap();
            fs::write(dir.join("blobs.json"), serde_json::to_vec(blobs).unwrap()).unwrap();
            dir
        };
        let kept = image_dir("ecr/app:v2", &["sha256:shared", "sha256:v2"]);
        let in_use = image_dir("ecr/app:v0", &["sha256:v0"]);
        let unused = image_dir("ecr/app:v1", &["sha256:shared", "sha256:v1"]);
        let staging = root.join("images").join("abc.123.staging");
        fs::create_dir_all(&staging).unwrap();
        for b in ["shared", "v0", "v1", "v2"] {
            let p = root.join("blobs").join(format!("sha256_{b}"));
            fs::write(&p, b).unwrap();
            age(&p);
        }
        let fresh_blob = root.join("blobs").join("sha256_downloading");
        fs::write(&fresh_blob, "x").unwrap();

        // A container still runs on v0 even though no service references it anymore.
        let cdir = root.join("containers").join("cluster-old");
        fs::create_dir_all(&cdir).unwrap();
        let meta = ContainerMeta {
            container_id: "cluster-old".into(),
            service_name: "app".into(),
            image: "ecr/app:v0".into(),
            container_ip: "10.88.0.9".into(),
            bind_ip: "127.0.0.1".into(),
            container_port: None,
            host_port: None,
            netns: "cl-old".into(),
            veth_host: "vhold".into(),
            cgroup_path: "/cluster/cluster-old".into(),
        };
        fs::write(cdir.join("meta.json"), serde_json::to_vec(&meta).unwrap()).unwrap();

        let keep: HashSet<String> = ["ecr/app:v2".to_string()].into();
        assert_eq!(rt.prune_unused_images(&keep).await.unwrap(), 1);
        assert!(kept.exists() && in_use.exists() && staging.exists());
        assert!(!unused.exists());
        let blob = |b: &str| root.join("blobs").join(format!("sha256_{b}")).exists();
        assert!(blob("shared") && blob("v2") && blob("v0"));
        assert!(!blob("v1"));
        assert!(fresh_blob.exists());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn caps_log_file_keeping_newest_lines() {
        let tmp = std::env::temp_dir().join(format!("oci-cap-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&tmp).unwrap();
        let path = tmp.join("app.log");
        let mut content = String::new();
        for i in 0..1000 {
            content.push_str(&format!("line-{i:04}\n"));
        }
        fs::write(&path, &content).unwrap();
        cap_log_file(&path, 4096);
        assert_eq!(fs::metadata(&path).unwrap().len(), 0);
        let rotated = fs::read_to_string(tmp.join("app.log.1")).unwrap();
        assert!(rotated.ends_with("line-0999\n"));
        assert!(rotated.len() <= 1024);
        // Under the cap: untouched.
        fs::write(&path, "small\n").unwrap();
        cap_log_file(&path, 4096);
        assert_eq!(fs::read_to_string(&path).unwrap(), "small\n");
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn read_log_tail_bounds_large_files_on_line_boundary() {
        let tmp = std::env::temp_dir().join(format!("oci-log-test-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&tmp).unwrap();
        let path = tmp.join("app.log");
        let mut content = String::new();
        for i in 0..500 {
            content.push_str(&format!("line-{i:04}-payload-0123456789\n"));
        }
        fs::write(&path, &content).unwrap();

        let (tail, end_pos) = read_log_tail(&path, 128).unwrap();
        assert_eq!(end_pos, content.len() as u64);
        assert!(tail.len() <= 128);
        assert!(tail.ends_with("line-0499-payload-0123456789\n"));
        // Dropped partial first line cleanly
        assert!(tail.lines().all(|l| l.starts_with("line-")));
        let _ = fs::remove_dir_all(&tmp);
    }
}
