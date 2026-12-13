# cluster

A lean, single-binary Rust container orchestrator and Pingora 0.9.1 L7 edge proxy backed by Postgres (such as PlanetScale Postgres) instead of etcd and Kubernetes.

## Architecture

![cluster architecture: GitHub Actions builds ARM64 images into Amazon ECR and deploys via cluster.toml; 1 to N identical Rust cluster nodes running Pingora and socket-activated Podman reconcile state from PlanetScale Postgres every second without etcd or Raft quorum. Visitors arrive through Cloudflare Tunnel into Pingora, you manage logs and exec over Tailscale, and nodes pull images from ECR, sync AWS Secrets Manager directly, and issue per-app AWS STS credentials.](docs/architecture.svg)

Regenerate the diagram after editing `scripts/generate-architecture-diagram.mjs`:

```bash
node scripts/generate-architecture-diagram.mjs
```

## Why

- Runs on **1, 2, or N identical nodes** with no Raft quorum or etcd snapshot drills.
- Replaces k3s, etcd, Traefik, Flux, External Secrets, Stakater Reloader, and service-mesh sidecars with ~200 MB per host (Pingora + agent + socket-activated Podman/crun + cloudflared).
- **Sequential drain-before-SIGTERM**: Pingora removes draining backends before containers receive `SIGTERM`.
- **Direct AWS Secrets Manager sync**: detects `VersionId` changes, injects secrets in memory only, and triggers rolling updates automatically.
- **ECS-style per-app AWS IAM**: serves short-lived `sts:AssumeRole` credentials per container without OIDC/IRSA.
- **First-class rolling and blue-green deploys** with automatic rollback, `depends_on` ordering, and persisted crash/OOM log tails.
- **At-most-once CronJobs** enforced by Postgres `UNIQUE (cron_job_name, scheduled_at)` with explicit IANA timezones and mandatory start/runtime timeouts.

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

Every node serves a read-only admin UI at `/ui` on its admin port (`:9443`). It shows nodes, services, live and recently ended instances, routes with blue/green weights and live Pingora metrics, deployments, cron jobs and runs, secret references and version digests, events, and a topology map from Cloudflare Tunnel through Pingora, routes, and services to instances, including `depends_on` links. A log viewer streams any instance's logs from whichever node runs it.

- **It needs `CLUSTER_ADMIN_TOKEN`** on every node; without a token the UI's data endpoints return 503. You sign in with the same token the CLI uses.
- **It never shows secret or env values.** Services and cron jobs expose env keys, secret refs, and digests only, and log tails load on demand.
- **It costs almost nothing:** the page is ~60 KB of static files compiled into the binary, the data comes from the node's local snapshot plus one aggregate Postgres query cached for 3 seconds, and the tab polls every 5 seconds only while visible.
- The only write actions are the existing bearer-gated `Run now` (cron) and `Sync` (secrets), each behind a confirmation.

To reach it at `cluster.josevalerio.com`, add an ingress rule to each node's `cloudflared` config and protect the hostname with a Cloudflare Access application (for example, allow only your email):

```yaml
ingress:
  - hostname: cluster.josevalerio.com
    service: http://localhost:9443
    path: ^/(ui.*|v1/ui/.*|v1/secrets/sync|v1/cron/.+/run)?$
  - service: http://localhost:8080
```

The path filter keeps `exec` and the raw admin API on Tailscale only. Over Tailscale, open `http://<node-tailscale-ip>:9443/ui`.

## Architecture

- `crates/cluster-core`: domain models, `cluster.toml` parser + topological `depends_on` sort, SQLx Postgres store, and atomic local disk snapshot cache.
- `crates/cluster-runtime`: `ContainerRuntime` trait, Bollard (Podman/Docker) client with ECR auth, cgroups v2 CPU weights (no CFS throttling), per-container log rotation, PTY exec, and image GC.
- `crates/cluster-proxy`: Pingora 0.9.0 HTTP/1.1, HTTP/2, and WebSocket proxy with `ArcSwap` hot routing tables, local-first load balancing, `X-Cluster-Slot` blue-green previews, passive health ejection, and optional Axiom metrics.
- `crates/cluster-agent`: level-triggered reconciler, Postgres leader lease, sequential drain-before-SIGTERM, automatic rollback, AWS Secrets Manager watcher, ECS-style STS credential broker, CronJob runner, and Tailscale admin HTTP/WebSocket API.
- `crates/cluster-cli`: the `cluster` binary.
