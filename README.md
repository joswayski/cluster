# cluster

A lean, single-binary Rust container orchestrator and Pingora 0.9.1 L7 edge proxy backed by Postgres (such as PlanetScale Postgres) instead of etcd and Kubernetes.

## Architecture

![cluster architecture: GitHub Actions builds ARM64 images into Amazon ECR and deploys via cluster.toml; 1 to N identical Rust cluster nodes running Pingora and daemonless runc reconcile state from PlanetScale Postgres without etcd or Raft quorum. Visitors arrive through Cloudflare Tunnel into Pingora, internal services resolve via cluster.internal and live /etc/hosts, the built-in Admin UI sits behind Cloudflare Access, and nodes pull images from ECR, sync AWS Secrets Manager directly, and issue per-app AWS STS credentials.](docs/architecture.svg)

Regenerate the diagram after editing `scripts/generate-architecture-diagram.mjs`:

```bash
node scripts/generate-architecture-diagram.mjs
```

## Why

- Runs on **1, 2, or N identical nodes** with no Raft quorum or etcd snapshot drills.
- Replaces k3s, etcd, Traefik, CoreDNS, Flux, External Secrets, Stakater Reloader, Radar, and container daemons with a single Rust binary (~25 MiB RSS) + daemonless `runc` (0 MiB container-daemon overhead) + `cloudflared`.
- **Zero-CoreDNS service discovery**: every HTTP service is auto-registered as `<service>` and `<service>.cluster.internal` on Pingora (`10.88.0.1:8080`), live-synced into every running container's `/etc/hosts` without restarts, and exposed via `CLUSTER_SERVICE_<NAME>_URL` env vars (immune to node VPC IP swaps).
- **Sequential drain-before-SIGTERM**: Pingora removes draining backends before containers receive `SIGTERM`.
- **Direct AWS Secrets Manager sync**: detects `VersionId` changes, injects secrets in memory only, and triggers rolling updates automatically.
- **ECS-style per-app AWS IAM**: serves short-lived `sts:AssumeRole` credentials per container at `169.254.170.2:9444` while blocking EC2 IMDS (`169.254.169.254`) from containers.
- **First-class rolling and blue-green deploys** with automatic rollback, `depends_on` ordering, and persisted crash/OOM log tails. Instances that never pass their health check fail after `deploy_timeout_seconds`, and a crash-looping generation is replaced with exponential backoff (5s doubling to 5 minutes) instead of on every tick.
- **At-most-once CronJobs** enforced by Postgres `UNIQUE (cron_job_name, scheduled_at)` with explicit IANA timezones, standard Unix day-of-week numbering (`0`/`7` = Sunday), real exit-code tracking, and mandatory start/runtime timeouts. A schedule may restrict day-of-month or day-of-week, not both.

## Commands

```bash
cluster init
cluster join --node-id ec2-1a --vpc-ip 10.0.1.10 --az us-east-1a
cluster status
cluster nodes

cluster apply cluster.example.toml --wait
cluster deploy caper-api --image ... --wait
cluster rollout caper-web --promote
cluster rollback caper-api
cluster restart caper-api
cluster scale caper-api 3

cluster logs caper-api --follow
cluster exec caper-api -- /bin/sh
cluster inspect caper-api
cluster events --service caper-api

cluster secrets sync
cluster cron list
cluster cron run cleanup-expired-sessions

cluster drain ec2-1a
cluster remove ec2-1a
cluster upgrade --binary /tmp/cluster --restart-service
```

## Admin UI

Every node serves a read-only admin UI at `/ui` on its loopback admin port (`127.0.0.1:9443`). It shows nodes, services, live and recently ended instances, routes with blue/green weights and live Pingora metrics, deployments, cron jobs and runs, secret references and version digests, events, and a topology map from Cloudflare Tunnel through Pingora, routes, and services to instances, including `depends_on` links. A log viewer streams any instance's logs from whichever node runs it.

- **Two auth modes (both secure):**
  - **Cloudflare Access (recommended):** bind `--admin-bind 127.0.0.1:9443`, enable `originRequest.access.required: true` in Cloudflare Tunnel, and set `CLUSTER_UI_CF_ACCESS_EMAIL` + `CLUSTER_UI_CF_ACCESS_AUD` on each node. Signing in through Cloudflare Access opens the dashboard directly with no second password and nothing stored in `localStorage`. Container `exec` and raw admin endpoints still strictly require `CLUSTER_ADMIN_TOKEN`.
  - **Bearer token fallback:** for direct Tailscale/SSH access without Cloudflare Access, sign in with `CLUSTER_ADMIN_TOKEN`. Without either auth method configured, the UI's data endpoints return `503`.
- Without `CLUSTER_ADMIN_TOKEN`, the raw admin API (`exec`, `logs`, `metrics`, `secrets sync`, `cron run`) only answers loopback callers on the node itself.
- **Never exposes secret or env values.** Services and cron jobs expose env keys, secret refs, and digests only, and log tails load on demand.
- **Near-zero overhead:** ~60 KB of static assets compiled into the binary (`Cache-Control: no-store`), served from the agent's in-memory snapshot plus one aggregate Postgres query cached for 3 seconds, polling every 5 seconds only while the tab is visible.
- The only write actions are `Run now` (cron) and `Sync` (secrets), each behind a confirmation.

To reach it at `cluster.josevalerio.com`, add a path-filtered ingress rule to your Cloudflare Tunnel with Access JWT verification enabled:

```yaml
ingress:
  - hostname: cluster.josevalerio.com
    service: http://127.0.0.1:9443
    path: ^/(ui.*|v1/ui/.*|v1/secrets/sync|v1/cron/.+/run)?$
    originRequest:
      access:
        required: true
        teamName: <your-team>
        audTag:
          - <your-access-app-aud>
  - service: http://127.0.0.1:8080
```

The path filter keeps `exec` and the raw admin API unreachable from Cloudflare.

## Architecture

- `crates/cluster-core`: domain models, `cluster.toml` parser + topological `depends_on` sort, SQLx Postgres store (PgBouncer-compatible), and atomic local disk snapshot cache.
- `crates/cluster-runtime`: `ContainerRuntime` trait, daemonless OCI/`runc` runtime (native OCI registry pull + overlayfs + `cluster0` bridge + zero-fork `/proc` health checks + live `/etc/hosts` sync + bounded log tailing), plus Bollard (Podman/Docker) fallback.
- `crates/cluster-proxy`: Pingora 0.9.1 HTTP/1.1, HTTP/2, and WebSocket proxy with `ArcSwap` hot routing tables, auto-registered `<service>` and `<service>.cluster.internal` routes, local-first load balancing, `X-Cluster-Slot` blue-green previews, passive health ejection, and optional Axiom metrics.
- `crates/cluster-agent`: level-triggered reconciler, Postgres server-clock leader lease, sequential drain-before-SIGTERM, automatic rollback, AWS Secrets Manager watcher, ECS-style STS credential broker, CronJob runner, admin HTTP/WebSocket API, and embedded Admin UI.
- `crates/cluster-cli`: the `cluster` binary.
