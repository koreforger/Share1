use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

// Static labels/buckets only: no request path, account, identity or operation ID.
const BOUNDS_US: [u64; 11] = [
    100, 500, 1000, 5000, 10000, 50000, 100000, 500000, 1000000, 5000000, 30000000,
];
#[derive(Default)]
pub struct Histogram {
    bins: [AtomicU64; 12],
    sum_us: AtomicU64,
}
impl Histogram {
    pub fn observe(&self, duration: Duration) {
        let micros = duration.as_micros().min(u64::MAX as u128) as u64;
        self.bins[BOUNDS_US.partition_point(|limit| *limit < micros)]
            .fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(micros, Ordering::Relaxed);
    }
    pub fn render(&self, name: &str, labels: &str) -> String {
        let mut text = String::new();
        let separator = if labels.is_empty() { "" } else { "," };
        let mut count = 0u64;
        for (i, bin) in self.bins.iter().enumerate() {
            count = count.saturating_add(bin.load(Ordering::Relaxed));
            let bound = BOUNDS_US
                .get(i)
                .map(|value| format!("{}", *value as f64 / 1000000.))
                .unwrap_or("+Inf".into());
            text.push_str(&format!(
                "{name}_bucket{{{labels}{separator}le=\"{bound}\"}} {count}\n"
            ));
        }
        let suffix = if labels.is_empty() {
            String::new()
        } else {
            format!("{{{labels}}}")
        };
        text.push_str(&format!(
            "{name}_count{suffix} {count}\n{name}_sum{suffix} {}\n",
            self.sum_us.load(Ordering::Relaxed) as f64 / 1000000.
        ));
        text
    }
}
#[derive(Default)]
pub struct Telemetry {
    pub response_budget_rejected: AtomicU64,
    pub peer_attempts: [AtomicU64; 2],
    pub peer_failures: [AtomicU64; 2],
    pub peer_duration: [Histogram; 2],
    pub replication_received: AtomicU64,
    pub replication_sent: AtomicU64,
    pub replication_success: AtomicU64,
    pub replication_failure: AtomicU64,
    pub replication_duration: Histogram,
    pub build_phases: [Histogram; 4],
    dataset_outcomes: [[AtomicU64; 7]; crate::contracts::DATASET_COUNT],
    dataset_stale: [AtomicU64; crate::contracts::DATASET_COUNT],
    dataset_unknown: [AtomicU64; crate::contracts::DATASET_COUNT],
    pub dataset_activations: [AtomicU64; crate::contracts::DATASET_COUNT],
    pub cleanup_deleted: AtomicU64,
    pub cleanup_deferred: AtomicU64,
    pub lease_failure: AtomicU64,
    pub lease_duration: Histogram,
    pub http_inflight: AtomicU64,
    pub http_rejected: AtomicU64,
    pub http_timeouts: AtomicU64,
    pub http_failed: AtomicU64,
    pub http_duration: [Histogram; 3],
    pub build_success: AtomicU64,
    pub build_failure: AtomicU64,
    pub build_duration: Histogram,
    pub download_rejected: AtomicU64,
}
impl Telemetry {
    pub fn outcome(&self, result: &crate::store::LookupResult) {
        let Some(index) = crate::contracts::dataset_index(result.dataset_id) else {
            return;
        };
        use crate::store::LookupStatus;
        let status = match result.status {
            LookupStatus::Found => 0,
            LookupStatus::NotFound => 1,
            LookupStatus::InvalidKey => 2,
            LookupStatus::DatasetUnavailable => 3,
            LookupStatus::SchemaMismatch => 4,
            LookupStatus::NotAuthorised => 5,
            LookupStatus::Failed => 6,
        };
        self.dataset_outcomes[index][status].fetch_add(1, Ordering::Relaxed);
        if result.stale {
            self.dataset_stale[index].fetch_add(1, Ordering::Relaxed);
        }
        if result.freshness_unknown {
            self.dataset_unknown[index].fetch_add(1, Ordering::Relaxed);
        }
    }
    pub fn render_dataset(&self, id: u32) -> String {
        let Some(index) = crate::contracts::dataset_index(id) else {
            return String::new();
        };
        let mut text = String::new();
        for (counter, status) in self.dataset_outcomes[index].iter().zip([
            "found",
            "not_found",
            "invalid_key",
            "dataset_unavailable",
            "schema_mismatch",
            "not_authorised",
            "failed",
        ]) {
            text.push_str(&format!(
                "dcs_dataset_lookups_total{{dataset=\"{id}\",status=\"{status}\"}} {}\n",
                counter.load(Ordering::Relaxed)
            ));
        }
        for (name, counter) in [
            ("dcs_dataset_stale_total", &self.dataset_stale[index]),
            (
                "dcs_dataset_freshness_unknown_total",
                &self.dataset_unknown[index],
            ),
            (
                "dcs_dataset_activations_total",
                &self.dataset_activations[index],
            ),
        ] {
            text.push_str(&format!(
                "{name}{{dataset=\"{id}\"}} {}\n",
                counter.load(Ordering::Relaxed)
            ));
        }
        text
    }
    pub fn render(&self) -> String {
        let mut text = String::new();
        for (name, counter) in [
            (
                "dcs_lookup_response_budget_rejected_total",
                &self.response_budget_rejected,
            ),
            ("dcs_http_inflight", &self.http_inflight),
            ("dcs_http_rejected_total", &self.http_rejected),
            ("dcs_http_timeouts_total", &self.http_timeouts),
            ("dcs_http_failures_total", &self.http_failed),
            ("dcs_build_success_total", &self.build_success),
            ("dcs_build_failure_total", &self.build_failure),
            ("dcs_download_rejected_total", &self.download_rejected),
            ("dcs_snapshot_cleanup_deleted_total", &self.cleanup_deleted),
            (
                "dcs_snapshot_cleanup_deferred_total",
                &self.cleanup_deferred,
            ),
            ("dcs_lease_renewal_failures_total", &self.lease_failure),
            (
                "dcs_replication_received_bytes_total",
                &self.replication_received,
            ),
            ("dcs_replication_stream_bytes_total", &self.replication_sent),
            ("dcs_replication_success_total", &self.replication_success),
            ("dcs_replication_failure_total", &self.replication_failure),
        ] {
            text.push_str(&format!("{name} {}\n", counter.load(Ordering::Relaxed)));
        }
        text.push_str("# TYPE dcs_http_request_duration_seconds histogram\n");
        for (histogram, route) in self.http_duration.iter().zip(["lookup", "admin", "other"]) {
            text.push_str(&histogram.render(
                "dcs_http_request_duration_seconds",
                &format!("route=\"{route}\""),
            ));
        }
        text.push_str("# TYPE dcs_build_duration_seconds histogram\n");
        text.push_str(&self.build_duration.render("dcs_build_duration_seconds", ""));
        text.push_str("# TYPE dcs_lease_renewal_duration_seconds histogram\n");
        text.push_str(
            &self
                .lease_duration
                .render("dcs_lease_renewal_duration_seconds", ""),
        );
        text.push_str("# TYPE dcs_build_phase_duration_seconds histogram\n");
        for (histogram, phase) in self
            .build_phases
            .iter()
            .zip(["source", "build", "publish", "activate"])
        {
            text.push_str(&histogram.render(
                "dcs_build_phase_duration_seconds",
                &format!("phase=\"{phase}\""),
            ));
        }
        text.push_str("# TYPE dcs_replication_duration_seconds histogram\n");
        text.push_str(
            &self
                .replication_duration
                .render("dcs_replication_duration_seconds", ""),
        );
        text.push_str("# TYPE dcs_peer_forward_duration_seconds histogram\n");
        for (index, action) in ["read", "write"].into_iter().enumerate() {
            text.push_str(&format!("dcs_peer_forward_attempts_total{{action=\"{action}\"}} {}\ndcs_peer_forward_failures_total{{action=\"{action}\"}} {}\n",self.peer_attempts[index].load(Ordering::Relaxed),self.peer_failures[index].load(Ordering::Relaxed)));
            text.push_str(&self.peer_duration[index].render(
                "dcs_peer_forward_duration_seconds",
                &format!("action=\"{action}\""),
            ));
        }
        text
    }
}
pub struct PeerAttempt<'a> {
    failures: &'a AtomicU64,
    histogram: &'a Histogram,
    started: std::time::Instant,
    succeeded: bool,
}
impl<'a> PeerAttempt<'a> {
    pub fn new(telemetry: &'a Telemetry, index: usize) -> Self {
        telemetry.peer_attempts[index].fetch_add(1, Ordering::Relaxed);
        Self {
            failures: &telemetry.peer_failures[index],
            histogram: &telemetry.peer_duration[index],
            started: std::time::Instant::now(),
            succeeded: false,
        }
    }
    pub fn succeed(&mut self) {
        self.succeeded = true;
    }
}
impl Drop for PeerAttempt<'_> {
    fn drop(&mut self) {
        self.histogram.observe(self.started.elapsed());
        if !self.succeeded {
            self.failures.fetch_add(1, Ordering::Relaxed);
        }
    }
}
pub struct PhaseTimer<'a> {
    histogram: &'a Histogram,
    started: std::time::Instant,
}
impl<'a> PhaseTimer<'a> {
    pub fn new(histogram: &'a Histogram) -> Self {
        Self {
            histogram,
            started: std::time::Instant::now(),
        }
    }
}
impl Drop for PhaseTimer<'_> {
    fn drop(&mut self) {
        self.histogram.observe(self.started.elapsed());
    }
}
pub struct Inflight<'a>(&'a AtomicU64);
impl<'a> Inflight<'a> {
    pub fn enter(counter: &'a AtomicU64) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}
impl Drop for Inflight<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn histogram_has_cumulative_boundaries_infinity_and_seconds_sum() {
        let histogram = Histogram::default();
        for micros in [0, 100, 101, 30000001] {
            histogram.observe(Duration::from_micros(micros));
        }
        let rendered = histogram.render("test_seconds", "route=\"lookup\"");
        assert!(rendered.contains("le=\"0.0001\"} 2\n"));
        assert!(rendered.contains("le=\"0.0005\"} 3\n"));
        assert!(rendered.contains("le=\"+Inf\"} 4\n"));
        assert!(rendered.contains("test_seconds_count{route=\"lookup\"} 4\n"));
        assert!(rendered.contains("test_seconds_sum{route=\"lookup\"} 30.000202\n"));
    }
    #[test]
    fn inflight_releases_on_early_return() {
        let counter = AtomicU64::new(0);
        {
            let _guard = Inflight::enter(&counter);
            assert_eq!(counter.load(Ordering::Relaxed), 1);
        }
        assert_eq!(counter.load(Ordering::Relaxed), 0);
    }
}
