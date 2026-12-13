use crate::secrets::SecretProvider;
use chrono::{DateTime, Duration, Utc};
use chrono_tz::Tz;
use cluster_core::{
    ConcurrencyPolicy, CronJob, CronRunStatus, MissedPolicy, Store, parse_five_field_cron,
};
use cluster_runtime::{ContainerRuntime, ContainerSpec};
use serde_json::json;
use std::str::FromStr;
use std::sync::Arc;
use tracing::{error, info, warn};

pub struct CronRunner {
    node_id: String,
    vpc_ip: String,
    store: Store,
    runtime: Arc<dyn ContainerRuntime>,
    secrets: Arc<dyn SecretProvider>,
}

impl CronRunner {
    pub fn new(
        node_id: String,
        vpc_ip: String,
        store: Store,
        runtime: Arc<dyn ContainerRuntime>,
        secrets: Arc<dyn SecretProvider>,
    ) -> Self {
        Self {
            node_id,
            vpc_ip,
            store,
            runtime,
            secrets,
        }
    }

    /// Evaluates all enabled cron jobs at `now` and atomically claims any due ticks.
    /// Fixes Kubernetes' CronJob silent stalls with mandatory start + runtime timeouts
    /// and Postgres `UNIQUE (cron_job_name, scheduled_at)` at-most-once locking.
    pub async fn tick_at(&self, now: DateTime<Utc>) -> anyhow::Result<usize> {
        let jobs = self.store.list_cron_jobs().await?;
        let mut started = 0usize;

        for job in jobs {
            if job.suspended {
                continue;
            }
            if let Some(scheduled_at) = due_tick_for_job(&job, now)
                && self.try_launch_job(&job, scheduled_at).await?
            {
                started += 1;
            }
        }
        Ok(started)
    }

    /// Triggers a CronJob immediately (used by `cluster cron run <job>`).
    pub async fn run_now(&self, job_name: &str) -> anyhow::Result<bool> {
        let job = self
            .store
            .get_cron_job(job_name)
            .await?
            .ok_or_else(|| anyhow::anyhow!("cron job '{job_name}' not found"))?;
        self.try_launch_job(&job, Utc::now()).await
    }

    async fn try_launch_job(
        &self,
        job: &CronJob,
        scheduled_at: DateTime<Utc>,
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
                if let Some(cid) = &run.container_id {
                    let _ = self.runtime.stop_and_remove(cid, 5).await;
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
                    for run in still_active {
                        if let Some(cid) = &run.container_id {
                            let _ = self.runtime.stop_and_remove(cid, 5).await;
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
            .claim_cron_run_with_policy(&job.name, scheduled_at, &self.node_id, forbid_concurrent)
            .await?
        else {
            // Another node won the unique Postgres lock or an active run blocked `Forbid`.
            return Ok(false);
        };

        let store = self.store.clone();
        let runtime = self.runtime.clone();
        let secrets = self.secrets.clone();
        let job = job.clone();
        let vpc_ip = self.vpc_ip.clone();
        let node_id = self.node_id.clone();

        tokio::spawn(async move {
            execute_claimed_run(store, runtime, secrets, job, run.id, vpc_ip, node_id).await;
        });

        Ok(true)
    }
}

async fn execute_claimed_run(
    store: Store,
    runtime: Arc<dyn ContainerRuntime>,
    secrets: Arc<dyn SecretProvider>,
    job: CronJob,
    run_id: i64,
    vpc_ip: String,
    node_id: String,
) {
    let start_deadline = std::time::Duration::from_secs(job.start_timeout_seconds.max(1) as u64);
    let max_runtime = std::time::Duration::from_secs(job.max_runtime_seconds.max(1) as u64);

    let start_result = tokio::time::timeout(start_deadline, async {
        runtime.pull_image(&job.image).await?;
        let services = store.list_services().await.unwrap_or_default();
        let proxy_ip = runtime.internal_proxy_ip().unwrap_or(&vpc_ip);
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
        let spec = ContainerSpec {
            instance_id: format!("cron-{run_id}"),
            service_name: format!("cron-{}", job.name),
            image: job.image.clone(),
            command: job.command.clone(),
            env,
            container_port: None,
            bind_ip: vpc_ip,
            memory_mb: job.memory_mb,
            cpu_weight: 100,
            scratch_dir: None,
            extra_hosts,
        };
        runtime.start_container(&spec).await
    })
    .await;

    let started = match start_result {
        Ok(Ok(s)) => s,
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
                    Some("start_timeout_seconds exceeded while pulling/starting image"),
                )
                .await;
            return;
        }
    };

    let _ = store
        .update_cron_run_started(run_id, &started.container_id)
        .await;

    let started_at = std::time::Instant::now();
    loop {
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
                    Some(&node_id),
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
                        Some(&node_id),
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

    // Search backwards from `last_scheduled_at` (or 1 minute before `now` if never scheduled).
    let lookback_start = job
        .last_scheduled_at
        .unwrap_or_else(|| now - Duration::seconds(65))
        .with_timezone(&tz);

    let mut due: Vec<DateTime<Utc>> = Vec::new();
    for tick in schedule.after(&lookback_start) {
        if tick > now_tz {
            break;
        }
        due.push(tick.with_timezone(&Utc));
        if due.len() >= 100 {
            break;
        }
    }

    let latest = *due.last()?;
    let lateness = now - latest;
    match job.missed_policy {
        MissedPolicy::Skip => {
            // Only fire if we are within 60 seconds of the scheduled minute.
            (lateness <= Duration::seconds(60)).then_some(latest)
        }
        MissedPolicy::RunLatest => {
            let deadline = Duration::seconds(i64::from(job.starting_deadline_seconds));
            (lateness <= deadline).then_some(latest)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use std::collections::BTreeMap;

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
}
