use chrono::Utc;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tracing::warn;

#[derive(Debug, Default, Clone, Serialize)]
pub struct RouteStats {
    pub requests: u64,
    pub status_2xx: u64,
    pub status_4xx: u64,
    pub status_5xx: u64,
    pub total_latency_ms: u64,
    pub max_latency_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct RequestMetricEvent {
    pub _time: String,
    pub node_id: String,
    pub service: String,
    pub route: String,
    pub instance_id: String,
    pub status: u16,
    pub latency_ms: u64,
}

#[derive(Debug, Default)]
pub struct RouteMetrics {
    stats: Mutex<HashMap<String, RouteStats>>,
    pending_events: Mutex<Vec<RequestMetricEvent>>,
    record_events: AtomicBool,
}

impl RouteMetrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn enable_event_recording(&self) {
        self.record_events.store(true, Ordering::Relaxed);
    }

    pub fn record(
        &self,
        node_id: &str,
        service: &str,
        route: &str,
        instance_id: &str,
        status: u16,
        latency_ms: u64,
    ) {
        {
            let mut map = self.stats.lock().unwrap();
            let entry = map.entry(route.to_string()).or_default();
            entry.requests += 1;
            match status {
                200..=399 => entry.status_2xx += 1,
                400..=499 => entry.status_4xx += 1,
                _ => entry.status_5xx += 1,
            }
            entry.total_latency_ms += latency_ms;
            if latency_ms > entry.max_latency_ms {
                entry.max_latency_ms = latency_ms;
            }
        }
        if self.record_events.load(Ordering::Relaxed) {
            let mut events = self.pending_events.lock().unwrap();
            if events.len() < 4096 {
                events.push(RequestMetricEvent {
                    _time: Utc::now().to_rfc3339(),
                    node_id: node_id.to_string(),
                    service: service.to_string(),
                    route: route.to_string(),
                    instance_id: instance_id.to_string(),
                    status,
                    latency_ms,
                });
            }
        }
    }

    pub fn snapshot(&self) -> HashMap<String, RouteStats> {
        self.stats.lock().unwrap().clone()
    }

    pub fn drain_events(&self) -> Vec<RequestMetricEvent> {
        let mut events = self.pending_events.lock().unwrap();
        std::mem::take(&mut *events)
    }

    /// Optional background flusher to Axiom for Linkerd-style golden signals without sidecars.
    pub fn spawn_axiom_flusher(self: Arc<Self>, token: String, dataset: String) {
        self.enable_event_recording();
        tokio::spawn(async move {
            let client = reqwest::Client::new();
            let url = format!("https://api.axiom.co/v1/datasets/{dataset}/ingest");
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
            loop {
                interval.tick().await;
                let batch = self.drain_events();
                if batch.is_empty() {
                    continue;
                }
                if let Err(err) = client
                    .post(&url)
                    .bearer_auth(&token)
                    .json(&batch)
                    .send()
                    .await
                {
                    warn!(error = %err, "failed to flush proxy metrics batch to Axiom");
                }
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn skips_event_buffer_unless_enabled() {
        let metrics = RouteMetrics::new();
        metrics.record("node-1", "caper-api", "caper.chat/api", "i1", 200, 5);
        assert_eq!(metrics.snapshot()["caper.chat/api"].requests, 1);
        assert!(metrics.drain_events().is_empty());

        metrics.enable_event_recording();
        metrics.record("node-1", "caper-api", "caper.chat/api", "i1", 200, 7);
        let events = metrics.drain_events();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].latency_ms, 7);
    }
}
