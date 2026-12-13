use arc_swap::ArcSwap;
use chrono::{TimeZone, Utc};
use cluster_agent::cron_runner::CronRunner;
use cluster_agent::iam::LocalIamBroker;
use cluster_agent::reconciler::{Agent, AgentConfig};
use cluster_agent::secrets::MemorySecretsProvider;
use cluster_core::{
    ClusterManifest, CronRunStatus, DeployStrategy, DeploymentStatus, Instance, InstanceStatus,
    NodeStatus, Slot, Store,
};
use cluster_proxy::RoutingTable;
use cluster_runtime::MemoryRuntime;
use std::sync::Arc;

/// Both tests reset the same database, so they must not run at the same time.
static DB_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn setup_test_store() -> Option<(tokio::sync::MutexGuard<'static, ()>, Store)> {
    let url = std::env::var("TEST_DATABASE_URL").ok()?;
    let guard = DB_LOCK.lock().await;
    let store = Store::connect(&url).await.expect("connect test postgres");
    store.migrate().await.expect("run migrations");
    // Truncate tables for clean isolated test state.
    sqlx::query(
        "TRUNCATE events, cron_runs, cron_jobs, deployments, routes, instances, services, nodes, leases RESTART IDENTITY CASCADE",
    )
    .execute(store.pool())
    .await
    .expect("truncate tables");
    sqlx::query("UPDATE cluster_state SET revision = 1 WHERE id = 1")
        .execute(store.pool())
        .await
        .unwrap();
    Some((guard, store))
}

fn make_agent(
    node_id: &str,
    vpc_ip: &str,
    store: Store,
    runtime: Arc<MemoryRuntime>,
    secrets: Arc<MemorySecretsProvider>,
    min_drain_ms: i64,
) -> Agent {
    let cache_path = std::env::temp_dir()
        .join(format!(
            "cluster-test-{node_id}-{}.json",
            uuid::Uuid::new_v4()
        ))
        .to_string_lossy()
        .to_string();
    let cfg = AgentConfig {
        node_id: node_id.into(),
        vpc_ip: vpc_ip.into(),
        az: "us-east-1a".into(),
        cache_path,
        min_drain_propagation_ms: min_drain_ms,
        skip_http_health_probe: true,
        ..Default::default()
    };
    let table = Arc::new(ArcSwap::from_pointee(RoutingTable::empty(node_id)));
    Agent::new(
        cfg,
        store,
        runtime,
        secrets,
        LocalIamBroker::new(None),
        table,
    )
}

#[tokio::test]
async fn end_to_end_2node_rolling_bluegreen_rollback_secrets_cron_and_drain() {
    let Some((_db, store)) = setup_test_store().await else {
        eprintln!("skipping Postgres e2e test (set TEST_DATABASE_URL to run)");
        return;
    };

    let rt1 = Arc::new(MemoryRuntime::new());
    let rt2 = Arc::new(MemoryRuntime::new());
    let secrets = Arc::new(MemorySecretsProvider::new());
    secrets.put(
        "production/apps/caper",
        "v1",
        r#"{"VALKEY_URL":"redis://v1"}"#,
    );

    let agent1 = make_agent(
        "node-1",
        "10.0.1.10",
        store.clone(),
        rt1.clone(),
        secrets.clone(),
        80,
    );
    let agent2 = make_agent(
        "node-2",
        "10.0.2.10",
        store.clone(),
        rt2.clone(),
        secrets.clone(),
        80,
    );
    agent1.register_node().await.unwrap();
    agent2.register_node().await.unwrap();

    // 1. Apply declarative manifest with secrets + cron + blue-green web service.
    let manifest = ClusterManifest::parse_toml(
        r#"
[services.caper-api]
image = "ecr/caper:v1"
replicas = 2
strategy = "rolling"
port = 3001
drain_seconds = 0
spread_across_nodes = true

[[services.caper-api.secrets]]
env = "VALKEY_URL"
secret_id = "production/apps/caper"
json_key = "VALKEY_URL"

[[services.caper-api.routes]]
host = "caper.chat"
path = "/api"
match_type = "prefix"

[services.caper-web]
image = "ecr/caper-web:v1"
replicas = 1
strategy = "blue-green"
port = 3000
drain_seconds = 0
depends_on = ["caper-api"]

[[services.caper-web.routes]]
host = "caper.chat"
path = "/"
match_type = "prefix"

[cron.cleanup]
schedule = "0 4 * * *"
timezone = "UTC"
image = "ecr/caper:v1"
command = ["--cleanup"]

[cron.cleanup.env]
CLEANUP_TOKEN = "cron-env-value-must-not-leak"
"#,
    )
    .unwrap();

    for name in manifest.service_deploy_order().unwrap() {
        store
            .apply_service(&name, &manifest.services[&name])
            .await
            .unwrap();
    }
    for (name, job) in &manifest.cron {
        store.apply_cron_job(name, job).await.unwrap();
    }

    // Reconcile both nodes so 2 caper-api replicas spread across node-1 and node-2.
    for _ in 0..3 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
    }

    let api_live = store.list_instances(Some("caper-api"), true).await.unwrap();
    assert_eq!(api_live.len(), 2);
    assert!(api_live.iter().all(|i| i.status == InstanceStatus::Healthy));
    let initial_cids: std::collections::HashSet<_> = api_live
        .iter()
        .filter_map(|i| i.container_id.clone())
        .collect();
    let nodes_used: std::collections::HashSet<_> =
        api_live.iter().map(|i| i.node_id.as_str()).collect();
    assert_eq!(
        nodes_used.len(),
        2,
        "caper-api should spread across both nodes"
    );

    // Initial baseline secrets sync after first boot records the digest WITHOUT triggering
    // a redundant second rollout of containers that already booted with the live secrets.
    let initial_synced = agent1.sync_secrets_once(None).await.unwrap();
    assert!(
        initial_synced.is_empty(),
        "initial baseline sync must not trigger redundant rollout, got {initial_synced:?}"
    );
    agent1.reconcile_once().await.unwrap();
    agent2.reconcile_once().await.unwrap();
    let after_baseline_cids: std::collections::HashSet<_> = store
        .list_instances(Some("caper-api"), true)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|i| i.container_id)
        .collect();
    assert_eq!(
        initial_cids, after_baseline_cids,
        "baseline secrets sync must leave existing healthy containers untouched"
    );

    // Crashing a healthy container immediately removes the dead container from the runtime
    // (no leaked stopped runc bundles) and schedules a replacement back to 2/2 healthy.
    let node1_api = store
        .list_instances(Some("caper-api"), true)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.node_id == "node-1")
        .expect("caper-api instance on node-1");
    let node1_api_cid = node1_api.container_id.expect("container_id on node-1");
    rt1.set_container_exited(&node1_api_cid, 137, false, "SIGKILL");
    for _ in 0..3 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
    }
    assert!(
        rt1.stopped_order().contains(&node1_api.id),
        "crashed container must be removed from runtime to prevent leaked stopped bundles"
    );
    assert_eq!(
        store
            .list_instances(Some("caper-api"), true)
            .await
            .unwrap()
            .into_iter()
            .filter(|i| i.status == InstanceStatus::Healthy)
            .count(),
        2,
        "caper-api must recover to 2/2 healthy after crash"
    );

    // Verify Pingora routing table has 2 healthy backends.
    assert_eq!(
        agent1
            .routing_table
            .load()
            .backend_count("caper-api", Slot::Blue),
        2
    );

    // 2. Rolling deploy v1 -> v2 with STRICT sequential drain-before-SIGTERM!
    let api_live = store.list_instances(Some("caper-api"), true).await.unwrap();
    let v1_ids: Vec<String> = api_live.iter().map(|i| i.id.clone()).collect();
    store
        .deploy_service_image("caper-api", "ecr/caper:v2", Some(DeployStrategy::Rolling))
        .await
        .unwrap();

    // Step 1: Surge first v2 replica + mark healthy -> first v1 enters Draining (NOT stopped yet!).
    agent1.reconcile_once().await.unwrap();
    agent2.reconcile_once().await.unwrap();
    agent1.reconcile_once().await.unwrap();
    agent2.reconcile_once().await.unwrap();

    let mid = store.list_instances(Some("caper-api"), true).await.unwrap();
    let draining_inst = mid
        .iter()
        .find(|i| i.status == InstanceStatus::Draining && v1_ids.contains(&i.id))
        .expect("expected an old v1 instance in Draining state before SIGTERM");

    // Sequential drain-before-SIGTERM invariant:
    // 1) Pingora has ALREADY excluded the draining instance from traffic pools.
    // 2) Neither node runtime has sent SIGTERM yet while inside the drain window.
    agent1.refresh_snapshot(true).await.unwrap();
    assert!(
        !agent1.routing_table.load().has_instance(&draining_inst.id),
        "draining instance must be excluded from Pingora routing table immediately"
    );
    assert!(
        !rt1.stopped_order().contains(&draining_inst.id)
            && !rt2.stopped_order().contains(&draining_inst.id),
        "SIGTERM must wait until drain window elapses"
    );

    // Wait past min_drain_propagation_ms so sequential SIGTERM completes, and finish second replica.
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    for _ in 0..4 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(90)).await;
    }

    let after_roll = store.list_instances(Some("caper-api"), true).await.unwrap();
    assert_eq!(after_roll.len(), 2);
    assert!(
        after_roll
            .iter()
            .all(|i| i.image == "ecr/caper:v2" && i.status == InstanceStatus::Healthy)
    );
    let latest_dep = store.list_deployments("caper-api", 1).await.unwrap();
    assert_eq!(latest_dep[0].status, DeploymentStatus::Succeeded);

    // 3. Automatic rollback when a bad v3 image OOMKills on startup!
    let v2_cids: std::collections::HashSet<_> = after_roll
        .iter()
        .filter_map(|i| i.container_id.clone())
        .collect();
    rt1.mark_image_oom("ecr/caper:v3-oom");
    rt2.mark_image_oom("ecr/caper:v3-oom");
    store
        .deploy_service_image(
            "caper-api",
            "ecr/caper:v3-oom",
            Some(DeployStrategy::Rolling),
        )
        .await
        .unwrap();

    for _ in 0..4 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
    }

    let svc = store.get_service("caper-api").await.unwrap().unwrap();
    assert_eq!(svc.image, "ecr/caper:v2", "auto-rollback should restore v2");
    let deps = store.list_deployments("caper-api", 1).await.unwrap();
    assert_eq!(deps[0].status, DeploymentStatus::RolledBack);
    assert_eq!(deps[0].failure_reason.as_deref(), Some("oom_killed"));
    assert!(
        deps[0]
            .failure_log_tail
            .as_deref()
            .unwrap_or("")
            .contains("out of memory")
    );
    // The v2 replicas that never stopped serving are adopted, not restarted.
    let after_rollback = store.list_instances(Some("caper-api"), true).await.unwrap();
    let after_rollback_cids: std::collections::HashSet<_> = after_rollback
        .iter()
        .filter_map(|i| i.container_id.clone())
        .collect();
    assert_eq!(
        after_rollback_cids, v2_cids,
        "rollback must keep the healthy v2 containers instead of replacing them"
    );
    assert!(
        after_rollback
            .iter()
            .all(|i| i.generation == svc.desired_generation && i.status == InstanceStatus::Healthy)
    );

    // A rollback after a config-only change (same image, new env) restores the old env,
    // not just the image, and keeps the replicas still running the old config.
    let before_change = store.get_service("caper-api").await.unwrap().unwrap();
    let mut bad_spec = manifest.services["caper-api"].clone();
    bad_spec.image = before_change.image.clone();
    bad_spec
        .env
        .insert("FEATURE_FLAG".into(), "broken-value".into());
    let (changed_svc, changed) = store.apply_service("caper-api", &bad_spec).await.unwrap();
    assert!(changed);
    assert_ne!(changed_svc.config_hash, before_change.config_hash);
    store
        .rollback_service("caper-api", Some("manual_rollback"), None)
        .await
        .unwrap();
    let restored = store.get_service("caper-api").await.unwrap().unwrap();
    assert!(!restored.env.contains_key("FEATURE_FLAG"));
    assert_eq!(restored.config_hash, before_change.config_hash);
    for _ in 0..3 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
    }
    let kept: std::collections::HashSet<_> = store
        .list_instances(Some("caper-api"), true)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|i| i.container_id)
        .collect();
    assert_eq!(kept, v2_cids, "config rollback must not restart replicas");

    // 4. Direct AWS Secrets Manager sync triggers rolling update with new secret value!
    secrets.put(
        "production/apps/caper",
        "v2",
        r#"{"VALKEY_URL":"redis://v2-rotated"}"#,
    );
    let synced = agent1.sync_secrets_once(Some("caper-api")).await.unwrap();
    assert_eq!(synced, vec!["caper-api"]);
    for _ in 0..5 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(90)).await;
    }
    let running_all: Vec<_> = rt1
        .running_containers()
        .into_iter()
        .chain(rt2.running_containers())
        .filter(|(_, c)| c.spec.service_name == "caper-api")
        .collect();
    assert_eq!(running_all.len(), 2);
    assert!(
        running_all
            .iter()
            .all(|(_, c)| c.spec.env.get("VALKEY_URL").map(String::as_str)
                == Some("redis://v2-rotated")),
        "all caper-api containers should receive rotated secret value"
    );

    // 5. Blue-green deploy on caper-web -> AwaitingCutover -> promote!
    store
        .deploy_service_image(
            "caper-web",
            "ecr/caper-web:v2",
            Some(DeployStrategy::BlueGreen),
        )
        .await
        .unwrap();
    for _ in 0..3 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
    }
    let web_dep = store.list_deployments("caper-web", 1).await.unwrap();
    assert_eq!(web_dep[0].status, DeploymentStatus::AwaitingCutover);
    // Both blue and green are simultaneously healthy before promotion!
    assert_eq!(
        agent1
            .routing_table
            .load()
            .backend_count("caper-web", Slot::Blue),
        1
    );
    assert_eq!(
        agent1
            .routing_table
            .load()
            .backend_count("caper-web", Slot::Green),
        1
    );

    let new_slot = store.promote_blue_green("caper-web").await.unwrap();
    assert_eq!(new_slot, Slot::Green);
    for _ in 0..3 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(90)).await;
    }
    assert_eq!(
        agent1
            .routing_table
            .load()
            .backend_count("caper-web", Slot::Blue),
        0
    );
    assert_eq!(
        agent1
            .routing_table
            .load()
            .backend_count("caper-web", Slot::Green),
        1
    );

    // 6. At-most-once CronJob execution across both nodes simultaneously!
    let cron1 = CronRunner::new(
        "node-1".into(),
        "10.0.1.10".into(),
        9444,
        store.clone(),
        rt1.clone(),
        secrets.clone(),
        LocalIamBroker::new(None),
    );
    let cron2 = CronRunner::new(
        "node-2".into(),
        "10.0.2.10".into(),
        9444,
        store.clone(),
        rt2.clone(),
        secrets.clone(),
        LocalIamBroker::new(None),
    );
    let tick = Utc.with_ymd_and_hms(2026, 6, 1, 4, 0, 10).unwrap();
    let (r1, r2) = tokio::join!(cron1.tick_at(tick), cron2.tick_at(tick));
    assert_eq!(
        r1.unwrap() + r2.unwrap(),
        1,
        "exactly one node must win the scheduled cron tick"
    );

    // 7. Node drain moves workloads from node-1 onto node-2 cleanly!
    store
        .set_node_status("node-1", NodeStatus::Draining)
        .await
        .unwrap();
    for _ in 0..5 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(90)).await;
    }
    let remaining_on_node1: Vec<_> = store
        .list_instances(None, true)
        .await
        .unwrap()
        .into_iter()
        .filter(|i| i.node_id == "node-1")
        .collect();
    assert!(
        remaining_on_node1.is_empty(),
        "node-1 should be completely drained"
    );

    // 8. The admin UI query returns metadata only: env keys without values and
    //    log-tail flags instead of log text, so neither can leak through the browser.
    let ui = store.admin_ui_extras().await.unwrap();
    let raw = ui.to_string();
    assert!(!raw.contains("cron-env-value-must-not-leak"));
    assert!(!raw.contains("out of memory"));
    assert!(!raw.contains("redis://v2-rotated"));
    assert_eq!(
        ui["cron_jobs"][0]["env_keys"],
        serde_json::json!(["CLEANUP_TOKEN"])
    );
    assert!(
        ui["deployments"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["status"] == "rolled_back" && d["has_log_tail"] == true)
    );
    let rolled_back_id = ui["deployments"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["status"] == "rolled_back" && d["has_log_tail"] == true)
        .unwrap()["id"]
        .as_i64()
        .unwrap();
    let tail = store
        .persisted_log_tail("deployment", rolled_back_id)
        .await
        .unwrap();
    assert!(tail.unwrap_or_default().contains("out of memory"));

    // 9. A deploy that replaces an unfinished one closes it instead of leaving it in_progress.
    let first = store
        .deploy_service_image("caper-api", "ecr/caper:v5", None)
        .await
        .unwrap();
    let second = store
        .deploy_service_image("caper-api", "ecr/caper:v6", None)
        .await
        .unwrap();
    let deps = store.list_deployments("caper-api", 2).await.unwrap();
    let first_now = deps.iter().find(|d| d.id == first.id).unwrap();
    assert_eq!(first_now.status, DeploymentStatus::Failed);
    assert!(first_now.finished_at.is_some());
    assert_eq!(
        store
            .active_deployment("caper-api")
            .await
            .unwrap()
            .map(|d| d.id),
        Some(second.id)
    );

    // 10. A node acting on a stale snapshot cannot mark a draining instance healthy again.
    let victim = store
        .list_instances(Some("caper-api"), true)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.status == InstanceStatus::Healthy)
        .unwrap();
    store.start_instance_drain(&victim.id).await.unwrap();
    let resurrected = store
        .update_instance_running(
            &victim.id,
            victim.container_id.as_deref().unwrap(),
            victim.host_port,
            InstanceStatus::Healthy,
        )
        .await
        .unwrap();
    assert!(!resurrected);
    assert_eq!(
        store
            .get_instance(&victim.id)
            .await
            .unwrap()
            .unwrap()
            .status,
        InstanceStatus::Draining
    );

    // 11. Promoting with no deployment awaiting cutover (so no healthy new slot) is refused
    // instead of blackholing traffic.
    let err = store.promote_blue_green("caper-web").await.unwrap_err();
    assert!(err.to_string().contains("awaiting cutover"), "{err}");
    assert_eq!(
        store
            .get_service("caper-web")
            .await
            .unwrap()
            .unwrap()
            .active_slot,
        Slot::Green
    );

    // 12. A manual run never moves the schedule, and a reaped run keeps its outcome when
    //     its container exits later.
    let before = store
        .get_cron_job("cleanup")
        .await
        .unwrap()
        .unwrap()
        .last_scheduled_at;
    let manual = store
        .claim_cron_run_with_policy("cleanup", Utc::now(), "node-2", false, false)
        .await
        .unwrap()
        .expect("manual run claimed");
    assert_eq!(
        store
            .get_cron_job("cleanup")
            .await
            .unwrap()
            .unwrap()
            .last_scheduled_at,
        before
    );
    store
        .finish_cron_run(manual.id, CronRunStatus::TimedOut, None, Some("reaped"))
        .await
        .unwrap();
    store
        .finish_cron_run(manual.id, CronRunStatus::Succeeded, Some(0), None)
        .await
        .unwrap();
    assert_eq!(
        store.cron_run_status(manual.id).await.unwrap(),
        Some(CronRunStatus::TimedOut)
    );

    // 13. A crash-looping service with no image to roll back to is replaced with backoff,
    //     not on every tick.
    rt2.mark_image_oom("ecr/crashy:v1");
    let crashy = ClusterManifest::parse_toml(
        r#"
[services.crashy]
image = "ecr/crashy:v1"
replicas = 1
drain_seconds = 0
"#,
    )
    .unwrap();
    store
        .apply_service("crashy", &crashy.services["crashy"])
        .await
        .unwrap();
    for _ in 0..10 {
        agent1.reconcile_once().await.unwrap();
        agent2.reconcile_once().await.unwrap();
    }
    let crashy_failed = store
        .list_instances(Some("crashy"), false)
        .await
        .unwrap()
        .into_iter()
        .filter(|i| i.status == InstanceStatus::Failed)
        .count();
    assert_eq!(
        crashy_failed, 2,
        "first crash is replaced at once, the second waits for backoff"
    );

    // 14. Replicas on a node that just went silent never count as healthy capacity, so the
    //     leader keeps serving from the outdated replica instead of draining it.
    let rt3 = Arc::new(MemoryRuntime::new());
    let agent3 = make_agent(
        "node-3",
        "10.0.3.10",
        store.clone(),
        rt3,
        secrets.clone(),
        80,
    );
    agent3.register_node().await.unwrap();
    let capacity = |image: &str| {
        ClusterManifest::parse_toml(&format!(
            "[services.capacity]\nimage = \"{image}\"\nreplicas = 1\ndrain_seconds = 0\n"
        ))
        .unwrap()
        .services["capacity"]
            .clone()
    };
    let (old_svc, _) = store
        .apply_service("capacity", &capacity("ecr/cap:v1"))
        .await
        .unwrap();
    let (new_svc, _) = store
        .apply_service("capacity", &capacity("ecr/cap:v2"))
        .await
        .unwrap();
    let place = |id: &str, node: &str, svc: &cluster_core::Service| Instance {
        id: id.into(),
        service_name: "capacity".into(),
        node_id: node.into(),
        slot: Slot::Blue,
        generation: svc.desired_generation,
        image: svc.image.clone(),
        config_hash: svc.config_hash.clone(),
        secrets_digest: String::new(),
        host_port: Some(4000),
        container_id: Some(format!("c-{id}")),
        status: InstanceStatus::Healthy,
        exit_reason: None,
        exit_code: None,
        log_tail: None,
        drain_started_at: None,
        started_at: Utc::now(),
        updated_at: Utc::now(),
    };
    store
        .insert_instance(&place("cap-old", "node-2", &old_svc))
        .await
        .unwrap();
    store
        .insert_instance(&place("cap-new", "node-3", &new_svc))
        .await
        .unwrap();
    sqlx::query(
        "UPDATE nodes SET last_heartbeat_at = now() - interval '1 minute' WHERE id = 'node-3'",
    )
    .execute(store.pool())
    .await
    .unwrap();
    // A fresh leader checks for stale nodes on its first tick.
    sqlx::query("DELETE FROM leases WHERE name = 'leader'")
        .execute(store.pool())
        .await
        .unwrap();
    let leader = make_agent(
        "node-4",
        "10.0.4.10",
        store.clone(),
        Arc::new(MemoryRuntime::new()),
        secrets.clone(),
        80,
    );
    leader.register_node().await.unwrap();
    leader.reconcile_once().await.unwrap();
    let status_of = |id: &'static str| {
        let store = store.clone();
        async move { store.get_instance(id).await.unwrap().unwrap().status }
    };
    assert_eq!(status_of("cap-new").await, InstanceStatus::Failed);
    assert_eq!(
        status_of("cap-old").await,
        InstanceStatus::Healthy,
        "the only replica left serving must not be drained"
    );

    // An hour later the silent node is forgotten; the others stay.
    sqlx::query(
        "UPDATE nodes SET last_heartbeat_at = now() - interval '61 minutes' WHERE id = 'node-3'",
    )
    .execute(store.pool())
    .await
    .unwrap();
    leader.reconcile_once().await.unwrap();
    leader.reconcile_once().await.unwrap();
    let nodes: Vec<String> = store
        .list_nodes()
        .await
        .unwrap()
        .into_iter()
        .map(|n| n.id)
        .collect();
    assert!(!nodes.contains(&"node-3".to_string()), "{nodes:?}");
    assert!(nodes.contains(&"node-2".to_string()), "{nodes:?}");
}

async fn tick(agents: &[&Agent], rounds: usize) {
    for _ in 0..rounds {
        for agent in agents {
            agent.reconcile_once().await.unwrap();
        }
    }
}

async fn live(store: &Store, service: &str) -> Vec<cluster_core::Instance> {
    store.list_instances(Some(service), true).await.unwrap()
}

#[tokio::test]
async fn promote_guard_crash_backoff_and_live_slot_refill() {
    let Some((_db, store)) = setup_test_store().await else {
        eprintln!("skipping Postgres e2e test (set TEST_DATABASE_URL to run)");
        return;
    };
    let rt = Arc::new(MemoryRuntime::new());
    let secrets = Arc::new(MemorySecretsProvider::new());
    let agent = make_agent(
        "node-1",
        "10.0.1.10",
        store.clone(),
        rt.clone(),
        secrets.clone(),
        0,
    );
    agent.register_node().await.unwrap();
    let manifest = ClusterManifest::parse_toml(
        r#"
[services.web]
image = "ecr/web:v1"
replicas = 1
strategy = "blue-green"
port = 3000
drain_seconds = 0

[services.worker]
image = "ecr/worker:v1"
replicas = 1
drain_seconds = 0
"#,
    )
    .unwrap();
    for (name, spec) in &manifest.services {
        store.apply_service(name, spec).await.unwrap();
    }
    tick(&[&agent], 3).await;
    assert_eq!(live(&store, "web").await.len(), 1);

    // Promoting with nothing awaiting cutover must refuse instead of flipping all traffic
    // to an empty slot.
    let err = store.promote_blue_green("web").await.unwrap_err();
    assert!(err.to_string().contains("awaiting cutover"), "{err}");
    assert_eq!(
        store.get_service("web").await.unwrap().unwrap().active_slot,
        Slot::Blue
    );

    // Blue-green deploy, and the live blue instance crashes before green is healthy: blue
    // must be replaced while the deployment waits for cutover, or nothing serves traffic.
    let blue = live(&store, "web").await.remove(0);
    store
        .deploy_service_image("web", "ecr/web:v2", None)
        .await
        .unwrap();
    rt.set_container_exited(blue.container_id.as_deref().unwrap(), 137, false, "killed");
    tick(&[&agent], 4).await;
    let dep = store.active_deployment("web").await.unwrap().unwrap();
    assert_eq!(dep.status, DeploymentStatus::AwaitingCutover);
    let web = live(&store, "web").await;
    assert!(
        web.iter().any(|i| i.slot == Slot::Blue
            && i.status == InstanceStatus::Healthy
            && i.image == "ecr/web:v1"),
        "live blue slot must be refilled with its v1 image, got {web:?}"
    );
    assert_eq!(store.promote_blue_green("web").await.unwrap(), Slot::Green);
    // A second promote has nothing left to promote.
    assert!(store.promote_blue_green("web").await.is_err());

    // A service crashing over and over is not restarted on every tick: the first crash is
    // replaced at once, the second one waits out a backoff.
    for round in 0..2 {
        let worker = live(&store, "worker").await;
        assert_eq!(worker.len(), 1, "round {round}: {worker:?}");
        rt.set_container_exited(worker[0].container_id.as_deref().unwrap(), 1, false, "boom");
        tick(&[&agent], 3).await;
    }
    assert!(
        live(&store, "worker").await.is_empty(),
        "second crash within the window must back off before rescheduling"
    );
    // Two failures wait 5s; age them past it instead of sleeping.
    sqlx::query("UPDATE instances SET updated_at = updated_at - interval '6 seconds' WHERE service_name = 'worker'")
        .execute(store.pool())
        .await
        .unwrap();
    tick(&[&agent], 2).await;
    assert_eq!(live(&store, "worker").await.len(), 1);
}

#[tokio::test]
async fn rollback_after_superseded_blue_green_keeps_live_slot() {
    let Some((_db, store)) = setup_test_store().await else {
        eprintln!("skipping Postgres e2e test (set TEST_DATABASE_URL to run)");
        return;
    };
    let rt = Arc::new(MemoryRuntime::new());
    let secrets = Arc::new(MemorySecretsProvider::new());
    let agent = make_agent("node-1", "10.0.1.10", store.clone(), rt, secrets, 0);
    agent.register_node().await.unwrap();
    let manifest = ClusterManifest::parse_toml(
        r#"
[services.web]
image = "ecr/web:v1"
replicas = 1
strategy = "blue-green"
port = 3000
drain_seconds = 0
"#,
    )
    .unwrap();
    store
        .apply_service("web", &manifest.services["web"])
        .await
        .unwrap();
    tick(&[&agent], 3).await;
    let blue = live(&store, "web").await.remove(0);

    // v2 waits for cutover on green and is then replaced by v3 before anyone promotes it.
    store
        .deploy_service_image("web", "ecr/web:v2", None)
        .await
        .unwrap();
    tick(&[&agent], 3).await;
    assert_eq!(
        store
            .active_deployment("web")
            .await
            .unwrap()
            .unwrap()
            .status,
        DeploymentStatus::AwaitingCutover
    );
    store
        .deploy_service_image("web", "ecr/web:v3", None)
        .await
        .unwrap();

    // v2 never served traffic, so rolling v3 back must return to the live v1, not push v2
    // into the live blue slot without a cutover.
    let prev = store
        .rollback_service("web", Some("manual_rollback"), None)
        .await
        .unwrap();
    assert_eq!(prev, "ecr/web:v1");
    tick(&[&agent], 4).await;
    // Green's v2 instance may still be draining; only what serves traffic matters here.
    let web: Vec<_> = live(&store, "web")
        .await
        .into_iter()
        .filter(|i| i.status != InstanceStatus::Draining)
        .collect();
    assert_eq!(web.len(), 1, "{web:?}");
    assert_eq!(web[0].id, blue.id, "the live v1 instance must be kept");
    assert_eq!(web[0].image, "ecr/web:v1");
    assert_eq!(web[0].status, InstanceStatus::Healthy);
}

#[tokio::test]
async fn added_column_does_not_break_prepared_statements() {
    // A migration that adds a column must not fail queries prepared before it. Through
    // PgBouncer such a failure repeats until the server connection is recycled.
    let Ok(url) = std::env::var("TEST_DATABASE_URL") else {
        eprintln!("skipping Postgres e2e test (set TEST_DATABASE_URL to run)");
        return;
    };
    let _db = DB_LOCK.lock().await;
    let store = Store::connect_with_options(&url, Some("added_column_test"), 1)
        .await
        .unwrap();
    sqlx::query("DROP SCHEMA added_column_test CASCADE")
        .execute(store.pool())
        .await
        .unwrap();
    let store = Store::connect_with_options(&url, Some("added_column_test"), 1)
        .await
        .unwrap();
    store.migrate().await.unwrap();
    let manifest = ClusterManifest::parse_toml(
        "[services.web]\nimage = \"ecr/web:v1\"\nreplicas = 1\nport = 3000\n",
    )
    .unwrap();
    let spec = &manifest.services["web"];
    store.apply_service("web", spec).await.unwrap();
    store.list_instances(None, true).await.unwrap();
    for table in ["services", "instances", "deployments"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER TABLE {table} ADD COLUMN added_later int"
        )))
        .execute(store.pool())
        .await
        .unwrap();
    }
    // `apply_service` reads the service row inside a transaction, where sqlx cannot retry.
    let applied = store.apply_service("web", spec).await;
    let listed = store.list_instances(None, true).await;
    sqlx::query("DROP SCHEMA added_column_test CASCADE")
        .execute(store.pool())
        .await
        .unwrap();
    applied.unwrap();
    listed.unwrap();
}

#[tokio::test]
async fn spread_services_rebalance_onto_nodes_that_join_later() {
    let Some((_db, store)) = setup_test_store().await else {
        eprintln!("skipping Postgres e2e test (set TEST_DATABASE_URL to run)");
        return;
    };
    let secrets = Arc::new(MemorySecretsProvider::new());
    let agent = |node: &str, ip: &str| {
        make_agent(
            node,
            ip,
            store.clone(),
            Arc::new(MemoryRuntime::new()),
            secrets.clone(),
            0,
        )
    };
    let (a, b, c) = (
        agent("node-a", "10.0.1.10"),
        agent("node-b", "10.0.2.10"),
        agent("node-c", "10.0.3.10"),
    );
    a.register_node().await.unwrap();
    let manifest = ClusterManifest::parse_toml(
        r#"
[services.api]
image = "ecr/api:v1"
replicas = 2
drain_seconds = 0
spread_across_nodes = true

[services.trio]
image = "ecr/trio:v1"
replicas = 3
drain_seconds = 0
spread_across_nodes = true

[services.solo]
image = "ecr/solo:v1"
replicas = 1
drain_seconds = 0
spread_across_nodes = true

[cron.nightly]
schedule = "0 4 * * *"
timezone = "UTC"
image = "ecr/api:v1"
"#,
    )
    .unwrap();
    for (name, spec) in &manifest.services {
        store.apply_service(name, spec).await.unwrap();
    }
    for (name, job) in &manifest.cron {
        store.apply_cron_job(name, job).await.unwrap();
    }
    tick(&[&a], 3).await;

    // Replicas per node, sorted by node id, plus every live instance id.
    let spread = |service: &'static str| {
        let store = store.clone();
        async move {
            let live = live(&store, service).await;
            assert!(
                live.iter().all(|i| i.status == InstanceStatus::Healthy),
                "{service}: {live:?}"
            );
            let mut per_node = std::collections::BTreeMap::new();
            for inst in &live {
                *per_node.entry(inst.node_id.clone()).or_insert(0) += 1;
            }
            let ids: std::collections::BTreeSet<String> = live.into_iter().map(|i| i.id).collect();
            (per_node.into_values().collect::<Vec<i32>>(), ids)
        }
    };
    assert_eq!(spread("api").await.0, vec![2]);
    assert_eq!(spread("trio").await.0, vec![3]);
    let (_, solo_ids) = spread("solo").await;

    // Two empty nodes join (as when AWS replaces dead ones): (2,0,0) settles at (1,1,0)
    // and (3,0,0) at (1,1,1), one surge-then-drain move at a time.
    b.register_node().await.unwrap();
    c.register_node().await.unwrap();
    tick(&[&a, &b, &c], 20).await;
    let (api, api_ids) = spread("api").await;
    let (trio, trio_ids) = spread("trio").await;
    assert_eq!(api, vec![1, 1]);
    assert_eq!(trio, vec![1, 1, 1]);

    // Balanced spreads stay put, and a single replica never moves.
    tick(&[&a, &b, &c], 6).await;
    assert_eq!(spread("api").await.1, api_ids);
    assert_eq!(spread("trio").await.1, trio_ids);
    assert_eq!(spread("solo").await.1, solo_ids);
    // Exactly one surge per move: api moved once and trio twice, nothing flapped.
    let ever = |service: &'static str| {
        let store = store.clone();
        async move {
            store
                .list_instances(Some(service), false)
                .await
                .unwrap()
                .len()
        }
    };
    assert_eq!((ever("api").await, ever("trio").await), (3, 5));

    // A draining node leaves due cron ticks to its ready peers.
    store
        .set_node_status("node-c", NodeStatus::Draining)
        .await
        .unwrap();
    let cron = |node: &str| {
        CronRunner::new(
            node.into(),
            "10.0.9.10".into(),
            9444,
            store.clone(),
            Arc::new(MemoryRuntime::new()),
            secrets.clone(),
            LocalIamBroker::new(None),
        )
    };
    let due = Utc.with_ymd_and_hms(2026, 6, 1, 4, 0, 10).unwrap();
    assert_eq!(cron("node-c").tick_at(due).await.unwrap(), 0);
    assert_eq!(cron("node-a").tick_at(due).await.unwrap(), 1);
}
