use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DatasetRuntimePolicy {
    pub enabled: Option<bool>,
    pub readiness_required: Option<bool>,
    pub resource_class: Option<String>,
    pub desired_freshness_seconds: Option<u64>,
    pub source_timeout_seconds: Option<u64>,
    pub retention_seconds: Option<u64>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceClassPolicy {
    pub max_build_memory_bytes: usize,
    #[serde(default = "one_build")]
    pub max_concurrent_builds: usize,
}
fn one_build() -> usize {
    1
}
#[derive(Debug, Serialize, PartialEq)]
pub struct DatasetFreshness {
    pub desired_freshness_seconds: Option<u64>,
    pub source_age_ms: Option<u64>,
    pub within_desired_freshness: Option<bool>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimePolicy {
    pub retention: RetentionPolicy,
    pub max_concurrent_builds: usize,
    pub resource_classes: std::collections::BTreeMap<String, ResourceClassPolicy>,
    pub dataset_overrides: std::collections::BTreeMap<u32, DatasetRuntimePolicy>,
    pub lease_seconds: i32,
    pub lease_renew_seconds: u64,
    pub lease_check_timeout_seconds: u64,
    pub sql_connect_timeout_seconds: u64,
    pub sql_source_timeout_seconds: u64,
    pub metadata_poll_seconds: u64,
    pub peer_connect_timeout_ms: u64,
    pub peer_read_timeout_ms: u64,
    pub peer_metadata_poll_seconds: u64,
    pub peer_knowledge_ttl_seconds: u64,
    pub peer_write_timeout_seconds: u64,
    pub peer_download_timeout_seconds: u64,
    pub max_downloads: usize,
    pub refresh_jitter_seconds: u64,
    pub retry_min_seconds: u64,
    pub retry_max_seconds: u64,
    pub max_batch_operations: usize,
    pub max_request_bytes: usize,
    pub max_response_bytes: usize,
    pub replication_bytes_per_second: u64,
    pub authority_max_age_seconds: u64,
}
impl Default for RuntimePolicy {
    fn default() -> Self {
        Self {
            retention: RetentionPolicy::default(),
            max_concurrent_builds: 1,
            resource_classes: Default::default(),
            dataset_overrides: Default::default(),
            lease_seconds: 10,
            lease_renew_seconds: 3,
            lease_check_timeout_seconds: 6,
            sql_connect_timeout_seconds: 5,
            sql_source_timeout_seconds: 180,
            metadata_poll_seconds: 2,
            peer_connect_timeout_ms: 2000,
            peer_read_timeout_ms: 250,
            peer_metadata_poll_seconds: 5,
            peer_knowledge_ttl_seconds: 15,
            peer_write_timeout_seconds: 10,
            peer_download_timeout_seconds: 120,
            max_downloads: 2,
            refresh_jitter_seconds: 15,
            retry_min_seconds: 2,
            retry_max_seconds: 60,
            max_batch_operations: 1000,
            max_request_bytes: 1048576,
            max_response_bytes: 2097152,
            replication_bytes_per_second: 0,
            authority_max_age_seconds: 30,
        }
    }
}
impl RuntimePolicy {
    pub fn validate(&self) -> Result<(), String> {
        self.retention.validate()?;
        if !(1..=32).contains(&self.max_concurrent_builds) {
            return Err("max_concurrent_builds must be between1 and32".into());
        }
        if crate::contracts::DATASETS
            .iter()
            .all(|d| !self.dataset_enabled(d.id))
        {
            return Err("at least one dataset must be enabled".into());
        }
        if self.resource_classes.len() > 32
            || self.resource_classes.iter().any(|(name, p)| {
                name.is_empty()
                    || name.len() > 64
                    || !name
                        .bytes()
                        .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
                    || p.max_build_memory_bytes < 1048576
                    || !(1..=32).contains(&p.max_concurrent_builds)
            })
        {
            return Err("invalid resource class name/count or memory budget".into());
        }
        if self.dataset_overrides.iter().any(|(id, p)| {
            crate::contracts::dataset(*id).is_none()
                || (!self.dataset_enabled(*id) && self.dataset_required(*id))
                || p.resource_class
                    .as_ref()
                    .is_some_and(|name| !self.resource_classes.contains_key(name))
                || p.desired_freshness_seconds
                    .is_some_and(|n| !(1..=31536000).contains(&n))
                || p.source_timeout_seconds
                    .is_some_and(|n| !(1..=3600).contains(&n))
                || p.retention_seconds
                    .is_some_and(|n| !(60..=2592000).contains(&n))
        }) {
            return Err("invalid dataset runtime override: unknown ID or unsafe freshness/deadline/retention bound".into());
        }
        if !(3..=300).contains(&self.lease_seconds)
            || self.lease_renew_seconds == 0
            || self.lease_renew_seconds.saturating_mul(2) >= self.lease_seconds as u64
            || self.lease_check_timeout_seconds == 0
            || self.lease_check_timeout_seconds >= self.lease_seconds as u64
            || self.sql_connect_timeout_seconds == 0
            || self.sql_connect_timeout_seconds > self.lease_check_timeout_seconds
            || !(1..=3600).contains(&self.sql_source_timeout_seconds)
            || !(1..=300).contains(&self.metadata_poll_seconds)
            || !(1..=60000).contains(&self.peer_connect_timeout_ms)
            || !(1..=60000).contains(&self.peer_read_timeout_ms)
            || self.peer_metadata_poll_seconds > 300
            || !(1..=3600).contains(&self.peer_knowledge_ttl_seconds)
            || !(1..=3600).contains(&self.peer_write_timeout_seconds)
            || !(1..=86400).contains(&self.peer_download_timeout_seconds)
            || !(1..=64).contains(&self.max_downloads)
            || self.refresh_jitter_seconds > 300
            || self.retry_min_seconds == 0
            || self.retry_max_seconds < self.retry_min_seconds
            || self.retry_max_seconds > 3600
            || !(1..=1000).contains(&self.max_batch_operations)
            || !(256..=1048576).contains(&self.max_request_bytes)
            || !(256..=2097152).contains(&self.max_response_bytes)
            || self.replication_bytes_per_second > 10737418240
            || (self.replication_bytes_per_second > 0 && self.replication_bytes_per_second < 1024)
            || !(1..=3600).contains(&self.authority_max_age_seconds)
        {
            return Err(
                "invalid runtime policy: unsafe lease/deadline/resource/protocol bounds".into(),
            );
        }
        Ok(())
    }
    pub fn build_memory_bytes(&self, dataset: u32) -> Option<usize> {
        self.dataset_overrides
            .get(&dataset)
            .and_then(|p| p.resource_class.as_ref())
            .and_then(|name| self.resource_classes.get(name))
            .map(|p| p.max_build_memory_bytes)
    }
    pub fn dataset_enabled(&self, dataset: u32) -> bool {
        self.dataset_overrides
            .get(&dataset)
            .and_then(|p| p.enabled)
            .unwrap_or(true)
    }
    pub fn dataset_required(&self, dataset: u32) -> bool {
        self.dataset_overrides
            .get(&dataset)
            .and_then(|p| p.readiness_required)
            .unwrap_or(true)
    }
    pub fn source_timeout_seconds(&self, dataset: u32) -> u64 {
        self.dataset_overrides
            .get(&dataset)
            .and_then(|p| p.source_timeout_seconds)
            .unwrap_or(self.sql_source_timeout_seconds)
    }
    pub fn retention_seconds(&self, dataset: u32, default: u64) -> u64 {
        self.dataset_overrides
            .get(&dataset)
            .and_then(|p| p.retention_seconds)
            .unwrap_or(default)
    }
    pub fn desired_freshness_seconds(&self, dataset: u32) -> Option<u64> {
        self.dataset_overrides
            .get(&dataset)
            .and_then(|p| p.desired_freshness_seconds)
    }
    pub fn freshness(
        &self,
        dataset: u32,
        source_read_unix_ms: u64,
        now_ms: u64,
    ) -> DatasetFreshness {
        let target = self.desired_freshness_seconds(dataset);
        let age = (source_read_unix_ms > 0 && source_read_unix_ms <= now_ms)
            .then(|| now_ms - source_read_unix_ms);
        DatasetFreshness {
            desired_freshness_seconds: target,
            source_age_ms: age,
            within_desired_freshness: target
                .zip(age)
                .map(|(seconds, age)| age <= seconds.saturating_mul(1000)),
        }
    }
    pub fn retry_delay(&self, failures: u32) -> std::time::Duration {
        std::time::Duration::from_secs(
            self.retry_min_seconds
                .saturating_mul(1u64 << failures.saturating_sub(1).min(16))
                .min(self.retry_max_seconds),
        )
    }
    pub fn jitter(&self, seed: u64) -> std::time::Duration {
        std::time::Duration::from_millis(if self.refresh_jitter_seconds == 0 {
            0
        } else {
            seed % (self.refresh_jitter_seconds * 1000 + 1)
        })
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionPolicy {
    pub cleanup_interval_seconds: u64,
    pub snapshot_generations: usize,
    pub history_seconds: Option<u64>,
    pub retry_horizon_seconds: Option<u64>,
    pub history_batch_size: usize,
}
impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            cleanup_interval_seconds: 60,
            snapshot_generations: 2,
            history_seconds: None,
            retry_horizon_seconds: None,
            history_batch_size: 1000,
        }
    }
}
impl RetentionPolicy {
    fn validate(&self) -> Result<(), String> {
        if !(1..=86400).contains(&self.cleanup_interval_seconds)
            || !(2..=100).contains(&self.snapshot_generations)
            || !(1..=10000).contains(&self.history_batch_size)
            || self
                .retry_horizon_seconds
                .is_some_and(|n| !(3600..=315360000).contains(&n))
            || self.history_seconds.is_some_and(|n| {
                !(3600..=315360000).contains(&n)
                    || self.retry_horizon_seconds.is_none_or(|retry| n < retry)
            })
        {
            return Err("unsafe retention policy: history expiry requires an explicit retry horizon and must retain it".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parallel_limits_are_explicit_bounded_and_default_to_serial() {
        assert_eq!(RuntimePolicy::default().max_concurrent_builds, 1);
        for n in [0, 33] {
            let policy: RuntimePolicy =
                serde_json::from_value(serde_json::json!({"max_concurrent_builds":n})).unwrap();
            assert!(policy.validate().is_err());
            let policy:RuntimePolicy=serde_json::from_value(serde_json::json!({"resource_classes":{"small":{"max_build_memory_bytes":1048576,"max_concurrent_builds":n}}})).unwrap();
            assert!(policy.validate().is_err());
        }
    }
    #[test]
    fn disabled_datasets_require_explicit_optional_readiness_and_an_enabled_dataset() {
        let policy: RuntimePolicy = serde_json::from_value(
            serde_json::json!({"dataset_overrides":{"1":{"enabled":false}}}),
        )
        .unwrap();
        assert!(policy.validate().is_err());
        let policy:RuntimePolicy=serde_json::from_value(serde_json::json!({"dataset_overrides":{"1":{"enabled":false,"readiness_required":false}}})).unwrap();
        policy.validate().unwrap();
        assert!(!policy.dataset_enabled(1));
        assert!(!policy.dataset_required(1));
        assert!(policy.dataset_enabled(2));
        assert!(policy.dataset_required(2));
        let overrides = crate::contracts::DATASETS
            .iter()
            .map(|d| {
                (
                    d.id,
                    DatasetRuntimePolicy {
                        enabled: Some(false),
                        readiness_required: Some(false),
                        ..Default::default()
                    },
                )
            })
            .collect();
        let policy = RuntimePolicy {
            dataset_overrides: overrides,
            ..Default::default()
        };
        assert!(policy.validate().is_err());
    }
    #[test]
    fn resource_classes_validate_names_references_and_inherit_without_implicit_limits() {
        let policy:RuntimePolicy=serde_json::from_value(serde_json::json!({"resource_classes":{"small":{"max_build_memory_bytes":1048576}},"dataset_overrides":{"1":{"resource_class":"small"}}})).unwrap();
        policy.validate().unwrap();
        assert_eq!(policy.build_memory_bytes(1), Some(1048576));
        assert_eq!(policy.build_memory_bytes(2), None);
        for invalid in [
            serde_json::json!({"resource_classes":{"small":{"max_build_memory_bytes":1024}}}),
            serde_json::json!({"dataset_overrides":{"1":{"resource_class":"unknown"}}}),
            serde_json::json!({"resource_classes":{"bad/name":{"max_build_memory_bytes":1048576}}}),
        ] {
            let policy: RuntimePolicy = serde_json::from_value(invalid).unwrap();
            assert!(policy.validate().is_err());
        }
    }
    #[test]
    fn dataset_overrides_validate_bounds_preserve_defaults_and_never_invent_source_freshness() {
        let policy:RuntimePolicy=serde_json::from_value(serde_json::json!({"dataset_overrides":{"1":{"desired_freshness_seconds":2,"source_timeout_seconds":7,"retention_seconds":90}}})).unwrap();
        policy.validate().unwrap();
        assert_eq!(policy.source_timeout_seconds(1), 7);
        assert_eq!(policy.source_timeout_seconds(2), 180);
        assert_eq!(policy.retention_seconds(1, 300), 90);
        assert_eq!(policy.retention_seconds(2, 300), 300);
        assert_eq!(
            policy.freshness(1, 1000, 3000).within_desired_freshness,
            Some(true)
        );
        assert_eq!(
            policy.freshness(1, 1000, 3001).within_desired_freshness,
            Some(false)
        );
        assert_eq!(policy.freshness(1, 0, 3000).within_desired_freshness, None);
        assert_eq!(policy.freshness(1, 3001, 3000).source_age_ms, None);
        assert_eq!(
            policy.freshness(2, 1000, 3000).within_desired_freshness,
            None
        );
        for invalid in [
            serde_json::json!({"999":{"source_timeout_seconds":1}}),
            serde_json::json!({"1":{"source_timeout_seconds":0}}),
            serde_json::json!({"1":{"desired_freshness_seconds":0}}),
            serde_json::json!({"1":{"retention_seconds":59}}),
        ] {
            let value: RuntimePolicy =
                serde_json::from_value(serde_json::json!({"dataset_overrides":invalid})).unwrap();
            assert!(value.validate().is_err());
        }
    }
    #[test]
    fn defaults_validate_partial_overrides_and_unknown_fields_fail() {
        RuntimePolicy::default().validate().unwrap();
        let policy: RuntimePolicy =
            serde_json::from_str(r#"{"max_downloads":4,"max_batch_operations":20}"#).unwrap();
        assert_eq!(policy.max_downloads, 4);
        assert_eq!(policy.lease_seconds, 10);
        policy.validate().unwrap();
        assert!(serde_json::from_str::<RuntimePolicy>(r#"{"typo":3}"#).is_err());
        let invalid = RuntimePolicy {
            lease_renew_seconds: 5,
            ..Default::default()
        };
        assert!(invalid.validate().is_err());
        let invalid = RuntimePolicy {
            max_request_bytes: 1048577,
            ..Default::default()
        };
        assert!(invalid.validate().is_err());
    }
    #[test]
    fn retry_and_jitter_are_bounded_and_configurable() {
        let policy = RuntimePolicy {
            retry_min_seconds: 3,
            retry_max_seconds: 10,
            refresh_jitter_seconds: 2,
            ..Default::default()
        };
        assert_eq!(policy.retry_delay(1).as_secs(), 3);
        assert_eq!(policy.retry_delay(2).as_secs(), 6);
        assert_eq!(policy.retry_delay(u32::MAX).as_secs(), 10);
        assert!(policy.jitter(u64::MAX) <= std::time::Duration::from_secs(2));
        assert_eq!(
            RuntimePolicy {
                refresh_jitter_seconds: 0,
                ..policy
            }
            .jitter(123),
            std::time::Duration::ZERO
        );
    }
}

/// A node-wide paced transfer budget. Cancellation discards its unspent wait;
/// it does not reserve future capacity or build an unbounded waiter backlog.
pub struct TransferBudget {
    bytes_per_second: u64,
    gate: tokio::sync::Mutex<tokio::time::Instant>,
}
impl TransferBudget {
    pub fn new(bytes_per_second: u64) -> Self {
        Self {
            bytes_per_second,
            gate: tokio::sync::Mutex::new(tokio::time::Instant::now()),
        }
    }
    pub async fn acquire(&self, bytes: usize) {
        if self.bytes_per_second == 0 || bytes == 0 {
            return;
        }
        let mut next = self.gate.lock().await;
        let delay = std::time::Duration::from_secs_f64(bytes as f64 / self.bytes_per_second as f64);
        let deadline = (*next).max(tokio::time::Instant::now()) + delay;
        tokio::time::sleep_until(deadline).await;
        *next = deadline;
    }
}

pub struct RetryState {
    failures: u32,
    due: std::time::Instant,
}
impl Default for RetryState {
    fn default() -> Self {
        Self {
            failures: 0,
            due: std::time::Instant::now(),
        }
    }
}
impl RetryState {
    pub fn ready(&self) -> bool {
        std::time::Instant::now() >= self.due
    }
    pub fn record(&mut self, success: bool, policy: &RuntimePolicy) {
        if success {
            self.failures = 0;
            self.due = std::time::Instant::now();
        } else {
            self.failures = self.failures.saturating_add(1);
            self.due = std::time::Instant::now() + policy.retry_delay(self.failures);
        }
    }
}

#[cfg(test)]
mod transfer_tests {
    use super::*;
    #[tokio::test]
    async fn transfer_budget_paces_and_cancelled_wait_does_not_leave_debt() {
        let budget = std::sync::Arc::new(TransferBudget::new(1024));
        let before = tokio::time::Instant::now();
        budget.acquire(64).await;
        assert!(before.elapsed() >= std::time::Duration::from_millis(60));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), budget.acquire(1024))
                .await
                .is_err()
        );
        let before = tokio::time::Instant::now();
        budget.acquire(16).await;
        assert!(before.elapsed() < std::time::Duration::from_millis(500));
        TransferBudget::new(0).acquire(usize::MAX).await;
    }
    #[test]
    fn failed_retries_wait_and_success_resets() {
        let mut retry = RetryState::default();
        assert!(retry.ready());
        retry.record(false, &RuntimePolicy::default());
        assert!(!retry.ready());
        retry.record(true, &RuntimePolicy::default());
        assert!(retry.ready());
    }
}
