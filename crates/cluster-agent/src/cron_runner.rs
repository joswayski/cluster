use crate::iam::LocalIamBroker;
use crate::secrets::SecretProvider;
use chrono::{DateTime, Duration, Utc};
use chrono_tz::Tz;
use cluster_core::{
    ConcurrencyPolicy, CronJob, CronRunStatus, MissedPolicy, Store, parse_five_field_cron,
};
use cluster_runtime::{ContainerRuntime, ContainerSpec};
use serde_json::json;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use tracing::{error, info, warn};

pub struct CronRunner {
    node_id: String,
    vpc_ip: String,
    iam_broker_port: i32,
    store: Store,
    runtime: Arc<dyn ContainerRuntime>,
    secrets: Arc<dyn SecretProvider>,
    iam: LocalIamBroker,
    /// Jobs whose stored schedule failed to parse, already reported once.
    invalid_schedules: Mutex<HashSet<String>>,
}

impl CronRunner {
    pub fn new(
        node_id: String,
        vpc_ip: String,
        iam_broker_port: i32,
        store: Store,
        runtime: Arc<dyn ContainerRuntime>,
        secrets: Arc<dyn SecretProvider>,
        iam: LocalIamBroker,
    ) -> Self {
        Self {
            node_id,
            vpc_ip,
            iam_broker_port,
            store,
            runtime,
            secrets,
            iam,
            invalid_schedules: Mutex::new(HashSet::new()),
        }
    }

    /// Reaps stuck or orphaned runs, then evaluates all enabled cron jobs at `now` and
    /// atomically claims any due ticks. Mandatory start + runtime timeouts prevent
    /// Kubernetes-style silent CronJob stalls, and Postgres `UNIQUE (cron_job_name,
    /// scheduled_at)` keeps every tick at-most-once.
    pub async fn tick_at(&self, now: DateTime<Utc>) -> anyhow::Result<usize> {
        let jobs = self.store.list_cron_jobs().await?;
        let by_name: HashMap<&str, &CronJob> = jobs.iter().map(|j| (j.name.as_str(), j)).collect();
        if let Err(err) = self.reap_runs(&by_name).await {
            warn!(error = %err, "reaping stuck cron runs failed");
        }

        let mut started = 0usize;
        // Looked up only once a job is due. A draining (or offline) node leaves due ticks to
        // its Ready peers, so `cluster drain --wait` is never held up by a run started late.
        let mut node_ready = None;
        for job in &jobs {
            if job.suspended {
                continue;
            }
            if let Err(err) = parse_five_field_cron(&job.schedule)
                && self
                    .invalid_schedules
                    .lock()
                    .unwrap()
                    .insert(job.name.clone())
            {
                // Stored before stricter validation (such as day-of-month plus day-of-week):
                // say so once instead of silently never running it.
                error!(job = %job.name, schedule = %job.schedule, error = %err, "cron job schedule is invalid; it will not run until re-applied");
            }
            let Some(scheduled_at) = due_tick_for_job(job, now) else {
                continue;
            };
            if node_ready.is_none() {
                let nodes = self.store.list_nodes().await?;
                node_ready =
                    Some(nodes.iter().any(|n| {
                        n.id == self.node_id && n.status == cluster_core::NodeStatus::Ready
                    }));
            }
            if node_ready == Some(false) {
                break;
            }
            // One job's failure (e.g. a Postgres blip while reaping) must not skip the rest.
            match self.try_launch_job(job, scheduled_at, true).await {
                Ok(true) => started += 1,
                Ok(false) => {}
                Err(err) => warn!(job = %job.name, error = %err, "cron job launch failed"),
            }
        }
        Ok(started)
    }

    /// Triggers a CronJob immediately (used by `cluster cron run <job>`). Returns `None`
    /// when no such job exists, otherwise whether a run started (`false` when its
    /// concurrency policy skipped it).
    pub async fn run_now(&self, job_name: &str) -> anyhow::Result<Option<bool>> {
        let Some(job) = self.store.get_cron_job(job_name).await? else {
            return Ok(None);
        };
        self.try_launch_job(&job, Utc::now(), false).await.map(Some)
    }

    /// Cleans up after an agent restart: cron containers run under a `runc run` child of
    /// the previous agent process, so nothing tracks them any more. Stops any that are
    /// still running and fails their runs.
    pub async fn recover_after_restart(&self) -> anyhow::Result<()> {
        let runs = self.store.list_cron_runs(None, 200).await?;
        for run in runs.iter().filter(|r| {
            r.node_id == self.node_id
                && matches!(r.status, CronRunStatus::Starting | CronRunStatus::Running)
        }) {
            if let Some(cid) = &run.container_id {
                let _ = self.runtime.stop_and_remove(cid, 5).await;
            }
            self.iam.revoke_by_instance(&format!("cron-{}", run.id));
        }
        let failed = self.store.fail_unfinished_cron_runs(&self.node_id).await?;
        if failed > 0 {
            warn!(failed, "failed cron runs interrupted by an agent restart");
        }
        Ok(())
    }

    /// Backstop for active runs nobody will finish otherwise, on every tick for every job
    /// (including suspended, removed and not-yet-due ones, which `try_launch_job` never
    /// looks at):
    /// - any run past its job's start + runtime limits plus a minute, whoever owns it (a hung
    ///   start, or an owner that died or lost Postgres for good);
    /// - runs owned by a node that no longer exists.
    ///
    /// A run on a node that is merely offline keeps its limits: the node may only have lost
    /// Postgres briefly while its container keeps running.
    async fn reap_runs(&self, jobs: &HashMap<&str, &CronJob>) -> anyhow::Result<()> {
        let active = self.store.list_all_active_cron_runs().await?;
        if active.is_empty() {
            return Ok(());
        }
        let mut node_ids: Option<HashSet<String>> = None;
        for run in active {
            let job = jobs.get(run.cron_job_name.as_str()).copied();
            if Utc::now() - run.started_at > run_limit(job) + Duration::seconds(60) {
                warn!(job = %run.cron_job_name, run_id = run.id, node = %run.node_id, "cron run exceeded its start and runtime limits; reaping");
                if run.node_id == self.node_id
                    && let Some(cid) = &run.container_id
                {
                    let _ = self.runtime.stop_and_remove(cid, 5).await;
                    self.iam.revoke_by_instance(&format!("cron-{}", run.id));
                }
                self.store
                    .finish_cron_run(
                        run.id,
                        CronRunStatus::TimedOut,
                        None,
                        Some("exceeded start/runtime timeout"),
                    )
                    .await?;
                continue;
            }
            if run.node_id != self.node_id {
                if node_ids.is_none() {
                    node_ids = Some(
                        self.store
                            .list_nodes()
                            .await?
                            .into_iter()
                            .map(|n| n.id)
                            .collect(),
                    );
                }
                if node_ids
                    .as_ref()
                    .is_some_and(|ids| !ids.contains(&run.node_id))
                {
                    self.store
                        .finish_cron_run(
                            run.id,
                            CronRunStatus::Failed,
                            None,
                            Some("its node was removed from the cluster"),
                        )
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn try_launch_job(
        &self,
        job: &CronJob,
        scheduled_at: DateTime<Utc>,
        scheduled: bool,
    ) -> anyhow::Result<bool> {
        let active = self.store.active_cron_runs(&job.name).await?;

        // Reap any active run that exceeded `start_timeout_seconds` or `max_runtime_seconds`
        // so a stuck image pull NEVER silently freezes future ticks like Kubernetes `Forbid`.
        let mut still_active = Vec::new();
        for run in active {
            let elapsed = Utc::now() - run.started_at;
            let limit = match run.status {
                CronRunStatus::Starting => Duration::seconds(i64::from(job.start_timeout_seconds)),
                _ => Duration::seconds(i64::from(job.max_runtime_seconds)),
            };
            if elapsed > limit {
                warn!(job = %job.name, run_id = run.id, "cron run exceeded timeout; reaping");
                // A run on another node is stopped by that node, which watches its status.
                if run.node_id == self.node_id
                    && let Some(cid) = &run.container_id
                {
                    let _ = self.runtime.stop_and_remove(cid, 5).await;
                    self.iam.revoke_by_instance(&format!("cron-{}", run.id));
                }
                self.store
                    .finish_cron_run(
                        run.id,
                        CronRunStatus::TimedOut,
                        None,
                        Some("exceeded start/runtime timeout"),
                    )
                    .await?;
            } else {
                still_active.push(run);
            }
        }

        if !still_active.is_empty() {
            match job.concurrency_policy {
                ConcurrencyPolicy::Forbid => {
                    info!(job = %job.name, "skipping tick because previous run is still active");
                    return Ok(false);
                }
                ConcurrencyPolicy::Replace => {
                    // A run of this very tick (or a later one) means another node already
                    // claimed it: replacing it would kill that run and then lose the claim.
                    if still_active.iter().any(|r| r.scheduled_at >= scheduled_at) {
                        return Ok(false);
                    }
                    // Only the owning node can stop a container; a peer's run is marked
                    // replaced here and its owner stops it when it sees the new status.
                    for run in still_active {
                        if run.node_id == self.node_id
                            && let Some(cid) = &run.container_id
                        {
                            let _ = self.runtime.stop_and_remove(cid, 5).await;
                            self.iam.revoke_by_instance(&format!("cron-{}", run.id));
                        }
                        self.store
                            .finish_cron_run(
                                run.id,
                                CronRunStatus::Failed,
                                None,
                                Some("replaced by newer scheduled tick"),
                            )
                            .await?;
                    }
                }
                ConcurrencyPolicy::Allow => {}
            }
        }

        let forbid_concurrent = job.concurrency_policy == ConcurrencyPolicy::Forbid;
        let Some(run) = self
            .store
            .claim_cron_run_with_policy(
                &job.name,
                scheduled_at,
                &self.node_id,
                forbid_concurrent,
                scheduled,
            )
            .await?
        else {
            // Another node won the unique Postgres lock or an active run blocked `Forbid`.
            return Ok(false);
        };

        let ctx = RunContext {
            store: self.store.clone(),
            runtime: self.runtime.clone(),
            secrets: self.secrets.clone(),
            iam: self.iam.clone(),
            iam_broker_port: self.iam_broker_port,
            vpc_ip: self.vpc_ip.clone(),
            node_id: self.node_id.clone(),
        };
        let job = job.clone();
        tokio::spawn(async move {
            execute_claimed_run(&ctx, &job, run.id).await;
            ctx.iam.revoke_by_instance(&format!("cron-{}", run.id));
        });

        Ok(true)
    }
}

/// How long a run of `job` may stay active: its start timeout plus its runtime limit.
fn run_limit(job: Option<&CronJob>) -> Duration {
    job.map_or(Duration::hours(24), |j| {
        Duration::seconds(i64::from(j.start_timeout_seconds) + i64::from(j.max_runtime_seconds))
    })
}

struct RunContext {
    store: Store,
    runtime: Arc<dyn ContainerRuntime>,
    secrets: Arc<dyn SecretProvider>,
    iam: LocalIamBroker,
    iam_broker_port: i32,
    vpc_ip: String,
    node_id: String,
}

async fn execute_claimed_run(ctx: &RunContext, job: &CronJob, run_id: i64) {
    let RunContext {
        store,
        runtime,
        secrets,
        iam,
        iam_broker_port,
        vpc_ip,
        node_id,
    } = ctx;
    let start_deadline = std::time::Duration::from_secs(job.start_timeout_seconds.max(1) as u64);
    let max_runtime = std::time::Duration::from_secs(job.max_runtime_seconds.max(1) as u64);

    // The deadline covers the pull and secret resolution only. Dropping `start_container`
    // halfway would leave a mount, network namespace or even a running container behind
    // with no run recording it.
    let prepared = tokio::time::timeout(start_deadline, async {
        runtime.pull_image(&job.image).await?;
        let services = store.list_services().await.unwrap_or_default();
        let proxy_ip = runtime.internal_proxy_ip().unwrap_or(vpc_ip);
        let (extra_hosts, mut env) =
            crate::reconciler::build_service_discovery(&services, proxy_ip);
        if !job.secret_refs.is_empty() {
            let resolved = secrets.resolve(&job.secret_refs).await?;
            for (k, v) in resolved.env {
                env.insert(k, v);
            }
        }
        for (k, v) in &job.env {
            env.insert(k.clone(), v.clone());
        }
        anyhow::Ok((extra_hosts, env))
    })
    .await;

    let (extra_hosts, mut env) = match prepared {
        Ok(Ok(v)) => v,
        Ok(Err(err)) => {
            error!(job = %job.name, run_id, error = %err, "cron container failed to start");
            let _ = store
                .finish_cron_run(run_id, CronRunStatus::Failed, None, Some(&err.to_string()))
                .await;
            return;
        }
        Err(_) => {
            let _ = store
                .finish_cron_run(
                    run_id,
                    CronRunStatus::TimedOut,
                    None,
                    Some("start_timeout_seconds exceeded while pulling image or resolving secrets"),
                )
                .await;
            return;
        }
    };

    let instance_id = format!("cron-{run_id}");
    if let Some(role_arn) = &job.iam_role_arn {
        let token =
            iam.issue_token_for_instance(&instance_id, &format!("cron-{}", job.name), role_arn);
        crate::iam::insert_container_credentials_env(&mut env, *iam_broker_port, &token);
    }
    let spec = ContainerSpec {
        instance_id,
        service_name: format!("cron-{}", job.name),
        image: job.image.clone(),
        command: job.command.clone(),
        env,
        container_port: None,
        bind_ip: vpc_ip.clone(),
        memory_mb: job.memory_mb,
        cpu_weight: 100,
        scratch_dir: None,
        extra_hosts,
    };
    let started = match runtime.start_container(&spec).await {
        Ok(s) => s,
        Err(err) => {
            error!(job = %job.name, run_id, error = %err, "cron container failed to start");
            let _ = store
                .finish_cron_run(run_id, CronRunStatus::Failed, None, Some(&err.to_string()))
                .await;
            return;
        }
    };

    let _ = store
        .update_cron_run_started(run_id, &started.container_id)
        .await;

    let started_at = std::time::Instant::now();
    let mut polls: u32 = 0;
    loop {
        polls = polls.wrapping_add(1);
        // Every ~5s, stop if another node already ended this run (Replace policy or reaping).
        if polls % 10 == 0
            && let Ok(Some(status)) = store.cron_run_status(run_id).await
            && !matches!(status, CronRunStatus::Starting | CronRunStatus::Running)
        {
            info!(job = %job.name, run_id, status = status.as_str(), "cron run ended elsewhere; stopping container");
            let _ = runtime.stop_and_remove(&started.container_id, 5).await;
            return;
        }
        if started_at.elapsed() >= max_runtime {
            let tail = runtime.tail_logs(&started.container_id, 50).await.ok();
            let _ = runtime.stop_and_remove(&started.container_id, 5).await;
            let _ = store
                .finish_cron_run(run_id, CronRunStatus::TimedOut, None, tail.as_deref())
                .await;
            let _ = store
                .record_event(
                    "cron.timed_out",
                    None,
                    Some(node_id),
                    None,
                    &format!(
                        "Cron job '{}' timed out after {}s",
                        job.name, job.max_runtime_seconds
                    ),
                    json!({ "cron_job": job.name, "run_id": run_id }),
                )
                .await;
            return;
        }

        match runtime.inspect_container(&started.container_id).await {
            Ok(info) if !info.running => {
                let tail = runtime.tail_logs(&started.container_id, 50).await.ok();
                let _ = runtime.stop_and_remove(&started.container_id, 1).await;
                let status = if info.exit_code == Some(0) {
                    CronRunStatus::Succeeded
                } else {
                    CronRunStatus::Failed
                };
                let _ = store
                    .finish_cron_run(run_id, status, info.exit_code, tail.as_deref())
                    .await;
                let _ = store
                    .record_event(
                        if status == CronRunStatus::Succeeded { "cron.succeeded" } else { "cron.failed" },
                        None,
                        Some(node_id),
                        None,
                        &format!("Cron job '{}' finished with exit {:?}", job.name, info.exit_code),
                        json!({ "cron_job": job.name, "run_id": run_id, "exit_code": info.exit_code }),
                    )
                    .await;
                return;
            }
            _ => {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        }
    }
}

/// Computes whether a CronJob has a due scheduled timestamp at `now`, respecting
/// its explicit IANA timezone, `missed_policy`, and `starting_deadline_seconds`.
pub fn due_tick_for_job(job: &CronJob, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let schedule = parse_five_field_cron(&job.schedule).ok()?;
    let tz = Tz::from_str(&job.timezone).ok()?;
    let now_tz = now.with_timezone(&tz);

    // A tick older than this window can never fire, so only search inside it: Skip fires
    // within 60 seconds of the scheduled minute, RunLatest within the starting deadline.
    // Bounding the search keeps a job that was suspended or idle for days from scanning
    // (and capping out on) every missed tick.
    let window = match job.missed_policy {
        MissedPolicy::Skip => Duration::seconds(60),
        MissedPolicy::RunLatest => Duration::seconds(i64::from(job.starting_deadline_seconds)),
    };
    let earliest = now - window - Duration::seconds(1);
    let lookback_start = job
        .last_scheduled_at
        .map_or(earliest, |last| last.max(earliest))
        .with_timezone(&tz);

    let latest = schedule
        .after(&lookback_start)
        .take_while(|tick| *tick <= now_tz)
        .last()?
        .with_timezone(&Utc);
    (now - latest <= window).then_some(latest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use std::collections::BTreeMap;

    #[test]
    fn due_tick_fires_after_a_long_gap_since_the_last_run() {
        let job = CronJob {
            name: "minutely".into(),
            schedule: "* * * * *".into(),
            timezone: "UTC".into(),
            image: "img:1".into(),
            command: vec![],
            env: BTreeMap::new(),
            secret_refs: vec![],
            iam_role_arn: None,
            memory_mb: 256,
            concurrency_policy: ConcurrencyPolicy::Forbid,
            missed_policy: MissedPolicy::Skip,
            starting_deadline_seconds: 300,
            start_timeout_seconds: 60,
            max_runtime_seconds: 900,
            suspended: false,
            // Suspended (or down) for three days: far more than 100 missed ticks.
            last_scheduled_at: Some(Utc.with_ymd_and_hms(2026, 1, 12, 7, 0, 0).unwrap()),
            updated_at: Utc::now(),
        };
        let now = Utc.with_ymd_and_hms(2026, 1, 15, 7, 3, 10).unwrap();
        assert_eq!(
            due_tick_for_job(&job, now),
            Some(Utc.with_ymd_and_hms(2026, 1, 15, 7, 3, 0).unwrap())
        );
    }

    #[test]
    fn due_tick_respects_timezone_and_missed_policy() {
        let mut job = CronJob {
            name: "nightly".into(),
            schedule: "0 2 * * *".into(),
            timezone: "America/New_York".into(),
            image: "img:1".into(),
            command: vec![],
            env: BTreeMap::new(),
            secret_refs: vec![],
            iam_role_arn: None,
            memory_mb: 256,
            concurrency_policy: ConcurrencyPolicy::Forbid,
            missed_policy: MissedPolicy::Skip,
            starting_deadline_seconds: 300,
            start_timeout_seconds: 60,
            max_runtime_seconds: 900,
            suspended: false,
            last_scheduled_at: None,
            updated_at: Utc::now(),
        };

        // 02:00 EST in January is 07:00 UTC. At 07:00:20 UTC it is due.
        let on_time = Utc.with_ymd_and_hms(2026, 1, 15, 7, 0, 20).unwrap();
        assert_eq!(
            due_tick_for_job(&job, on_time),
            Some(Utc.with_ymd_and_hms(2026, 1, 15, 7, 0, 0).unwrap())
        );

        // 3 minutes late: Skip policy drops it, RunLatest catches up within 300s deadline.
        let late = Utc.with_ymd_and_hms(2026, 1, 15, 7, 3, 0).unwrap();
        job.last_scheduled_at = Some(Utc.with_ymd_and_hms(2026, 1, 14, 7, 0, 0).unwrap());
        assert_eq!(due_tick_for_job(&job, late), None);

        job.missed_policy = MissedPolicy::RunLatest;
        assert_eq!(
            due_tick_for_job(&job, late),
            Some(Utc.with_ymd_and_hms(2026, 1, 15, 7, 0, 0).unwrap())
        );
    }

    #[test]
    fn every_minute_job_resumes_after_long_suspension() {
        let job = CronJob {
            name: "minutely".into(),
            schedule: "* * * * *".into(),
            timezone: "UTC".into(),
            image: "img:1".into(),
            command: vec![],
            env: BTreeMap::new(),
            secret_refs: vec![],
            iam_role_arn: None,
            memory_mb: 256,
            concurrency_policy: ConcurrencyPolicy::Forbid,
            missed_policy: MissedPolicy::Skip,
            starting_deadline_seconds: 300,
            start_timeout_seconds: 60,
            max_runtime_seconds: 900,
            suspended: false,
            // Last ran a week ago: far more than 100 missed ticks.
            last_scheduled_at: Some(Utc.with_ymd_and_hms(2026, 1, 8, 7, 0, 0).unwrap()),
            updated_at: Utc::now(),
        };
        let now = Utc.with_ymd_and_hms(2026, 1, 15, 7, 0, 20).unwrap();
        assert_eq!(
            due_tick_for_job(&job, now),
            Some(Utc.with_ymd_and_hms(2026, 1, 15, 7, 0, 0).unwrap())
        );
    }
}
