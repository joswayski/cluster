use chrono::Utc;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tracing::warn;

#[derive(Debug, Default, Clone, Serialize)]
pub struct RouteStats {
    pub requests: u64,
    pub status_2xx: u64,
    pub status_4xx: u64,
    pub status_5xx: u64,
    /// Sum of latencies over `latency_samples` requests. Upgraded connections (`101`)
    /// count as requests but not as latency samples, since their duration is the
    /// session length.
    pub total_latency_ms: u64,
    pub latency_samples: u64,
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
    dropped_events: AtomicU64,
}

/// Events buffered between Axiom flushes; further events are counted and dropped.
const MAX_PENDING_EVENTS: usize = 4096;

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
            if !map.contains_key(route) {
                map.insert(route.to_string(), RouteStats::default());
            }
            let Some(entry) = map.get_mut(route) else {
                return;
            };
            entry.requests += 1;
            match status {
                100..=399 => entry.status_2xx += 1,
                400..=499 => entry.status_4xx += 1,
                _ => entry.status_5xx += 1,
            }
            if status != 101 {
                entry.total_latency_ms += latency_ms;
                entry.latency_samples += 1;
                entry.max_latency_ms = entry.max_latency_ms.max(latency_ms);
            }
        }
        if self.record_events.load(Ordering::Relaxed) {
            let mut events = self.pending_events.lock().unwrap();
            if events.len() >= MAX_PENDING_EVENTS {
                self.dropped_events.fetch_add(1, Ordering::Relaxed);
            } else {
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
            let client = match reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
            {
                Ok(client) => client,
                Err(err) => {
                    warn!(error = %err, "failed to build Axiom client; proxy metrics flushing disabled");
                    return;
                }
            };
            let url = format!("https://api.axiom.co/v1/datasets/{dataset}/ingest");
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(10));
            loop {
                interval.tick().await;
                let dropped = self.dropped_events.swap(0, Ordering::Relaxed);
                if dropped > 0 {
                    warn!(
                        dropped,
                        "proxy metrics event buffer was full; events dropped since last flush"
                    );
                }
                let batch = self.drain_events();
                if batch.is_empty() {
                    continue;
                }
                let result = client
                    .post(&url)
                    .bearer_auth(&token)
                    .json(&batch)
                    .send()
                    .await
                    .and_then(reqwest::Response::error_for_status);
                if let Err(err) = result {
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

    #[test]
    fn websocket_upgrades_succeed_without_latency_samples() {
        let metrics = RouteMetrics::new();
        metrics.record("node-1", "gw", "caper.chat/ws", "i1", 101, 3_600_000);
        metrics.record("node-1", "gw", "caper.chat/ws", "i1", 200, 4);
        metrics.record("node-1", "gw", "caper.chat/ws", "", 503, 1);
        let stats = &metrics.snapshot()["caper.chat/ws"];
        assert_eq!(stats.requests, 3);
        assert_eq!(stats.status_2xx, 2);
        assert_eq!(stats.status_5xx, 1);
        assert_eq!(stats.latency_samples, 2);
        assert_eq!(stats.total_latency_ms, 5);
        assert_eq!(stats.max_latency_ms, 4);
    }

    #[test]
    fn counts_events_dropped_when_buffer_full() {
        let metrics = RouteMetrics::new();
        metrics.enable_event_recording();
        for _ in 0..MAX_PENDING_EVENTS + 3 {
            metrics.record("node-1", "svc", "r", "i1", 200, 1);
        }
        assert_eq!(metrics.drain_events().len(), MAX_PENDING_EVENTS);
        assert_eq!(metrics.dropped_events.load(Ordering::Relaxed), 3);
    }
}
