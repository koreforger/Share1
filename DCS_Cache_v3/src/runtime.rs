use crate::{
    api::AppState,
    snapshot::{self, Manifest},
    sql::SqlAuthority,
    store::{BuildSelection, DuplicatePolicy, SourceData, Store},
};
use fs2::FileExt;
use futures_util::{StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    fs::{self, File},
    path::PathBuf,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::io::AsyncWriteExt;

#[derive(Clone)]
pub struct RuntimeOptions {
    pub policy: crate::policy::RuntimePolicy,
    pub snapshot_root: PathBuf,
    pub sql: Option<Arc<SqlAuthority>>,
    pub refresh_seconds: u64,
    pub peers: Vec<String>,
    pub replication_token: Option<String>,
    pub reader_token: Option<String>,
    pub writer_token: Option<String>,
    pub min_free_bytes: u64,
    pub retention_seconds: u64,
    pub access_rules: Vec<crate::security::AccessRule>,
    pub refresh_policy: std::collections::BTreeMap<u32, u64>,
    pub max_inflight: usize,
    pub request_timeout_seconds: u64,
    pub max_build_memory_bytes: usize,
    pub min_records: std::collections::BTreeMap<u32, u64>,
    pub max_drop_fraction: f64,
    pub duplicate_policy: std::collections::BTreeMap<u32, DuplicatePolicy>,
}
pub struct Runtime {
    pub peer_directory: crate::routing::PeerDirectory,
    pub telemetry: crate::telemetry::Telemetry,
    pub options: RuntimeOptions,
    pub last_error: RwLock<Option<String>>,
    pub build_status: RwLock<Value>,
    pub retention_status: RwLock<Value>,
    pub requests: AtomicU64,
    pub lookups: AtomicU64,
    pub lookup_errors: AtomicU64,
    pub started: Instant,
    pub started_unix_ms: u64,
    pub local_head: RwLock<Option<Manifest>>,
    pub local_verified: RwLock<Option<Instant>>,
    _writer_lock: File,
    _temporary: Option<tempfile::TempDir>,
    pub(crate) local_ops_lock: std::sync::Mutex<()>,
    lease_worker_started: std::sync::atomic::AtomicBool,
    maintenance_worker_started: std::sync::atomic::AtomicBool,
    pub http_slots: Arc<tokio::sync::Semaphore>,
    pub download_slots: Arc<tokio::sync::Semaphore>,
    build_scheduler: Arc<crate::build_scheduler::BuildScheduler>,
    reserve_gate: tokio::sync::Mutex<()>,
    publication_gate: tokio::sync::Mutex<()>,
    local_reservation_gate: std::sync::Mutex<()>,
    active_store: RwLock<std::sync::Weak<RwLock<Arc<Store>>>>,
    maintenance_gate: Arc<tokio::sync::RwLock<()>>,
    #[cfg(test)]
    test_pause: std::sync::Mutex<Option<BuildTestPause>>,
    pub peer_client: reqwest::Client,
    pub transfer_budget: Arc<crate::policy::TransferBudget>,
}
#[cfg(test)]
type BuildTestPause = (
    u32,
    Arc<tokio::sync::Semaphore>,
    Arc<tokio::sync::Semaphore>,
);
#[derive(Serialize, Deserialize)]
struct LocalState {
    cluster_id: String,
    next_generation: u64,
}
struct BuildDiagnostic<'a> {
    runtime: &'a Runtime,
    datasets: Vec<u32>,
    started: Instant,
    finished: bool,
}
impl Drop for BuildDiagnostic<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.runtime
                .record_build(&self.datasets, "cancelled-draining", self.started, None);
        }
    }
}
fn valid_peer_url(peer: &str) -> bool {
    peer.len() <= 2048
        && reqwest::Url::parse(peer).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
        })
}
// Dropping/aborting an async caller does not cancel spawn_blocking. The permit
// must stay with the actual work, then return for publication/activation.
async fn blocking_stage<T: Send + 'static, P: Send + 'static>(
    permit: P,
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<(T, P), String> {
    tokio::task::spawn_blocking(move || {
        let result = work();
        (result, permit)
    })
    .await
    .map_err(|_| "blocking build stage failed".into())
}
impl Runtime {
    pub fn build_diagnostics(&self) -> Value {
        let mut result = self.build_status.read().unwrap().clone();
        let admission = self.build_scheduler.diagnostics();
        if admission["active_builds"].as_u64().unwrap_or(0) > 0 {
            result["state"] = json!("building");
        }
        result["admission"] = admission;
        result
    }
    fn record_build(
        &self,
        datasets: &[u32],
        state: &str,
        started: Instant,
        generation: Option<u64>,
    ) {
        let mut status = self.build_status.write().unwrap();
        if !status["datasets"].is_object() {
            status["datasets"] = json!({});
        }
        let row = json!({"state":state,"generation":generation,"duration_ms":started.elapsed().as_millis(),"updated_unix_ms":snapshot::now_ms()});
        for id in datasets {
            status["datasets"][id.to_string()] = row.clone();
        }
        status["state"] = json!(state);
    }
    pub fn validate_options(options: &RuntimeOptions) -> Result<(), String> {
        options.policy.validate()?;
        if options.peers.len() > 16 || options.peers.iter().any(|peer| !valid_peer_url(peer)) {
            return Err("peer list must contain at most16 absolute HTTP(S) base URLs without credentials, query or fragment".into());
        }
        if options.max_inflight == 0
            || options.max_inflight > 4096
            || options.request_timeout_seconds == 0
            || options.request_timeout_seconds > 3600
            || options.max_build_memory_bytes < 1048576
            || options
                .policy
                .resource_classes
                .values()
                .any(|p| p.max_build_memory_bytes > options.max_build_memory_bytes)
            || !options.max_drop_fraction.is_finite()
            || !(0. ..=1.).contains(&options.max_drop_fraction)
            || options
                .min_records
                .keys()
                .any(|id| crate::contracts::dataset(*id).is_none())
            || options
                .duplicate_policy
                .keys()
                .any(|id| crate::contracts::dataset(*id).is_none())
            || options.duplicate_policy.iter().any(|(id, policy)| {
                *policy == DuplicatePolicy::Deduplicate
                    && crate::contracts::dataset(*id).is_some_and(|d| d.kind == "fixed_map")
            })
            || options
                .refresh_policy
                .keys()
                .any(|id| crate::contracts::dataset(*id).is_none())
        {
            return Err("invalid resource or dataset policy configuration".into());
        }
        #[cfg(windows)]
        if let Some(std::path::Component::Prefix(prefix)) =
            options.snapshot_root.components().next()
            && !matches!(
                prefix.kind(),
                std::path::Prefix::Disk(_) | std::path::Prefix::VerbatimDisk(_)
            )
        {
            return Err("snapshot root must be local disk storage".into());
        }
        Ok(())
    }
    pub fn open(
        options: RuntimeOptions,
        temporary: Option<tempfile::TempDir>,
    ) -> Result<Arc<Self>, String> {
        Self::validate_options(&options)?;
        fs::create_dir_all(&options.snapshot_root).map_err(|e| e.to_string())?;
        let lock = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(options.snapshot_root.join("writer.lock"))
            .map_err(|e| e.to_string())?;
        lock.try_lock_exclusive()
            .map_err(|_| "snapshot root already belongs to a running node")?;
        if options.sql.is_none() {
            recover_local_attempts(&options.snapshot_root)?;
        }
        if let Some(sql) = &options.sql {
            *sql.checkpoint_root.write().unwrap() = Some(options.snapshot_root.clone());
        }
        let head = ["active.json", "previous.json", "fallback.json"]
            .iter()
            .find_map(|name| {
                File::open(options.snapshot_root.join(name))
                    .ok()
                    .and_then(|f| serde_json::from_reader::<_, Manifest>(f).ok())
                    .filter(|m| m.validate_available().is_ok())
            });
        if let (Some(sql), Some(head)) = (&options.sql, &head) {
            *sql.expected_identity.write().unwrap() = Some(head.cluster_id.clone());
        }
        let verified = head.as_ref().map(|_| Instant::now());
        let http_slots = Arc::new(tokio::sync::Semaphore::new(options.max_inflight));
        let transfer_budget = Arc::new(crate::policy::TransferBudget::new(
            options.policy.replication_bytes_per_second,
        ));
        let download_slots = Arc::new(tokio::sync::Semaphore::new(options.policy.max_downloads));
        let build_scheduler = crate::build_scheduler::BuildScheduler::new(
            options.policy.max_concurrent_builds,
            options.max_build_memory_bytes,
        )?;
        let peer_client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_millis(
                options.policy.peer_connect_timeout_ms,
            ))
            .pool_max_idle_per_host(2)
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Arc::new(Self {
            peer_directory: Default::default(),
            telemetry: Default::default(),
            options,
            last_error: RwLock::new(None),
            build_status: RwLock::new(json!({"state":"idle"})),
            retention_status: RwLock::new(json!({"state":"idle"})),
            requests: AtomicU64::new(0),
            lookups: AtomicU64::new(0),
            lookup_errors: AtomicU64::new(0),
            started: Instant::now(),
            started_unix_ms: snapshot::now_ms(),
            local_head: RwLock::new(head),
            local_verified: RwLock::new(verified),
            _writer_lock: lock,
            _temporary: temporary,
            local_ops_lock: std::sync::Mutex::new(()),
            lease_worker_started: std::sync::atomic::AtomicBool::new(false),
            maintenance_worker_started: std::sync::atomic::AtomicBool::new(false),
            http_slots,
            download_slots,
            build_scheduler,
            reserve_gate: tokio::sync::Mutex::new(()),
            publication_gate: tokio::sync::Mutex::new(()),
            local_reservation_gate: std::sync::Mutex::new(()),
            active_store: RwLock::new(std::sync::Weak::new()),
            maintenance_gate: Arc::new(tokio::sync::RwLock::new(())),
            #[cfg(test)]
            test_pause: std::sync::Mutex::new(None),
            peer_client,
            transfer_budget,
        }))
    }
    pub fn root(&self) -> &std::path::Path {
        &self.options.snapshot_root
    }
    pub(crate) fn fits_lookup_response(
        &self,
        operations: impl IntoIterator<Item = (u32, bool)>,
    ) -> bool {
        // Use the JSON upper bound for both transports: binary requests may use
        // bounded JSON peer forwarding. Reject before decoding/allocating values.
        let mut bytes = 512usize;
        for (dataset, fetch) in operations {
            let value = if fetch {
                crate::contracts::dataset(dataset)
                    .map(|d| d.max_json_value_bytes)
                    .unwrap_or(0)
            } else {
                0
            };
            bytes = bytes.saturating_add(320).saturating_add(value);
            if bytes > self.options.policy.max_response_bytes {
                return false;
            }
        }
        true
    }
    pub fn peer_urls(&self) -> Vec<String> {
        let mut peers = self.options.peers.clone();
        if let Some(sql) = &self.options.sql {
            if let Some(leader) = sql.leader_url.read().unwrap().clone() {
                peers.insert(0, leader);
            }
            peers.retain(|peer| peer.trim_end_matches('/') != sql.url.trim_end_matches('/'));
        }
        let mut seen = std::collections::HashSet::new();
        peers.retain(|peer| {
            valid_peer_url(peer) && seen.insert(peer.trim_end_matches('/').to_owned())
        });
        peers.truncate(17);
        peers
    }
    pub async fn refresh_peer_availability(&self) {
        #[derive(Deserialize)]
        struct Catalogue {
            cluster_id: String,
            datasets: Vec<Dataset>,
        }
        #[derive(Deserialize)]
        struct Dataset {
            dataset_id: u32,
            schema_version: u32,
            active_generation: u64,
        }
        let identity = self
            .options
            .sql
            .as_ref()
            .and_then(|sql| {
                sql.latest
                    .read()
                    .unwrap()
                    .as_ref()
                    .map(|head| head.cluster_id.clone())
            })
            .or_else(|| {
                self.local_head
                    .read()
                    .unwrap()
                    .as_ref()
                    .map(|head| head.cluster_id.clone())
            });
        let Some(identity) = identity else {
            return;
        };
        use futures_util::StreamExt;
        futures_util::stream::iter(self.peer_urls())
            .map(|peer| {
                let identity = &identity;
                async move {
                    let result = async {
                        let mut request = self
                            .peer_client
                            .get(format!("{}/v1/catalogue", peer.trim_end_matches('/')))
                            .timeout(Duration::from_millis(
                                self.options.policy.peer_read_timeout_ms,
                            ));
                        if let Some(token) = &self.options.reader_token {
                            request = request.bearer_auth(token);
                        }
                        let response = request.send().await.map_err(|_| ())?;
                        if !response.status().is_success() {
                            return Err(());
                        }
                        let bytes = crate::api::bounded_peer_body(
                            response,
                            self.options.policy.max_response_bytes,
                        )
                        .await
                        .map_err(|_| ())?;
                        let catalogue: Catalogue =
                            serde_json::from_slice(&bytes).map_err(|_| ())?;
                        if &catalogue.cluster_id != identity
                            || catalogue.datasets.is_empty()
                            || catalogue.datasets.len() > crate::contracts::DATASET_COUNT
                        {
                            return Err(());
                        }
                        let mut generations = crate::routing::Preferences::new();
                        for dataset in catalogue.datasets {
                            if crate::contracts::dataset(dataset.dataset_id).is_none()
                                || crate::contracts::decoder(
                                    dataset.dataset_id,
                                    dataset.schema_version,
                                )
                                .is_none()
                                || dataset.active_generation > i64::MAX as u64
                                || generations
                                    .insert(dataset.dataset_id, dataset.active_generation)
                                    .is_some()
                            {
                                return Err(());
                            }
                        }
                        self.peer_directory.observe(&peer, generations);
                        Ok(())
                    }
                    .await;
                    if result.is_err() {
                        self.peer_directory.failed(&peer);
                    }
                }
            })
            .buffer_unordered(3)
            .collect::<Vec<_>>()
            .await;
    }
    pub fn ensure_lease_worker(self: &Arc<Self>) {
        let Some(sql) = self.options.sql.clone() else {
            return;
        };
        if self.lease_worker_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let runtime = self.clone();
        tokio::spawn(async move {
            let mut timer = tokio::time::interval(Duration::from_secs(
                runtime.options.policy.lease_renew_seconds,
            ));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            timer.tick().await;
            loop {
                timer.tick().await;
                let started = Instant::now();
                match tokio::time::timeout(
                    Duration::from_secs(runtime.options.policy.lease_check_timeout_seconds),
                    sql.lease(),
                )
                .await
                {
                    Ok(Ok(())) => {}
                    _ => {
                        runtime
                            .telemetry
                            .lease_failure
                            .fetch_add(1, Ordering::Relaxed);
                        sql.is_leader.store(false, Ordering::Release);
                        *runtime.last_error.write().unwrap() =
                            Some("SQL authority unavailable; writes suspended".into());
                    }
                }
                runtime.telemetry.lease_duration.observe(started.elapsed());
            }
        });
    }
    pub fn observe_local_head(&self, manifest: &Manifest) {
        if manifest.validate_available().is_err() {
            return;
        }
        *self.local_head.write().unwrap() = Some(manifest.clone());
        *self.local_verified.write().unwrap() = Some(Instant::now());
    }
    pub(crate) fn reserve_local(&self) -> Result<(u64, String), String> {
        let _reservation = self.local_reservation_gate.lock().unwrap();
        let path = self.root().join("state.json");
        let mut state = if path.exists() {
            serde_json::from_reader::<_, LocalState>(File::open(&path).map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?
        } else {
            if self.root().join("active.json").exists() {
                return Err("local authority state missing; explicit recovery required".into());
            }
            LocalState {
                cluster_id: uuid::Uuid::new_v4().to_string(),
                next_generation: 0,
            }
        };
        state.next_generation = state
            .next_generation
            .checked_add(1)
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or("generation exhausted")?;
        snapshot::atomic_json(&path, &state)?;
        Ok((state.next_generation, state.cluster_id))
    }
    pub async fn build(
        &self,
        data_dir: PathBuf,
        old: Option<Arc<Store>>,
        dataset: Option<u32>,
    ) -> Result<Store, String> {
        if dataset.is_some_and(|id| !self.options.policy.dataset_enabled(id)) {
            return Err("dataset is disabled on this node".into());
        }
        let start = Instant::now();
        let result = self.build_with_diagnostics(data_dir, old, dataset).await;
        self.telemetry.build_duration.observe(start.elapsed());
        if result.is_ok() {
            self.telemetry.build_success.fetch_add(1, Ordering::Relaxed);
        } else {
            self.telemetry.build_failure.fetch_add(1, Ordering::Relaxed);
        }
        result
    }
    async fn build_with_diagnostics(
        &self,
        data_dir: PathBuf,
        old: Option<Arc<Store>>,
        dataset: Option<u32>,
    ) -> Result<Store, String> {
        let datasets: Vec<u32> = crate::contracts::DATASETS
            .iter()
            .filter(|d| {
                self.options.policy.dataset_enabled(d.id) && dataset.is_none_or(|id| id == d.id)
            })
            .map(|d| d.id)
            .collect();
        let budget = dataset
            .and_then(|id| self.options.policy.build_memory_bytes(id))
            .unwrap_or(self.options.max_build_memory_bytes);
        let classes: std::collections::BTreeSet<String> = datasets
            .iter()
            .filter_map(|id| {
                self.options
                    .policy
                    .dataset_overrides
                    .get(id)
                    .and_then(|p| p.resource_class.clone())
            })
            .collect();
        let classes = classes
            .into_iter()
            .map(|name| {
                let limit = self.options.policy.resource_classes[&name].max_concurrent_builds;
                (name, limit)
            })
            .collect();
        let files = self.maintenance_gate.clone().read_owned().await;
        let diagnostic_ids = datasets.clone();
        let mut permit = self
            .build_scheduler
            .try_acquire_classes(datasets, budget, classes)?;
        permit.protect_files(files);
        let mut diagnostic = BuildDiagnostic {
            runtime: self,
            datasets: diagnostic_ids,
            started: Instant::now(),
            finished: false,
        };
        self.record_build(&diagnostic.datasets, "building", diagnostic.started, None);
        let reserved = if let Some(sql) = &self.options.sql {
            let _reserve = self.reserve_gate.lock().await;
            let reservation = tokio::time::timeout(
                Duration::from_secs(self.options.policy.lease_check_timeout_seconds),
                sql.reserve(),
            )
            .await
            .map_err(|_| "SQL reservation deadline exceeded")??;
            permit.register_publication(reservation.0)?;
            tokio::time::timeout(
                Duration::from_secs(self.options.policy.lease_check_timeout_seconds),
                sql.start_refresh_attempt(reservation.0, reservation.1, dataset),
            )
            .await
            .map_err(|_| "SQL attempt deadline exceeded")??;
            Some(reservation)
        } else {
            None
        };
        let result = self
            .build_reserved(data_dir, old, dataset, reserved, permit)
            .await;
        if result.is_err()
            && let (Some(sql), Some((generation, epoch))) = (&self.options.sql, reserved)
            && !matches!(
                tokio::time::timeout(
                    Duration::from_secs(self.options.policy.lease_check_timeout_seconds),
                    sql.fail_refresh_attempt(generation, epoch)
                )
                .await,
                Ok(Ok(()))
            )
        {
            tracing::warn!(
                generation,
                epoch,
                "could not persist build failure; authority may have changed"
            );
        }
        self.record_build(
            &diagnostic.datasets,
            if result.is_ok() {
                "active"
            } else {
                "failed-retrying"
            },
            diagnostic.started,
            result.as_ref().ok().and_then(|s| {
                dataset
                    .and_then(|id| s.snapshot(id))
                    .map(|s| s.meta.generation)
                    .or(Some(s.generation))
            }),
        );
        diagnostic.finished = true;
        result
    }
    async fn build_reserved(
        &self,
        data_dir: PathBuf,
        old: Option<Arc<Store>>,
        dataset: Option<u32>,
        reserved: Option<(u64, u64)>,
        slot: crate::build_scheduler::BuildPermit,
    ) -> Result<Store, String> {
        // Reclaim aged uncommitted build remnants before disk admission, including
        // after repeated failures; current and fallback manifests remain protected.
        if let Some(current) = old.as_deref() {
            self.cleanup(current);
        }
        let free = fs2::available_space(self.root()).map_err(|e| e.to_string())?;
        let expected = old
            .as_ref()
            .map(|s| {
                s.manifest
                    .snapshots
                    .iter()
                    .map(|m| m.byte_length)
                    .sum::<u64>()
            })
            .unwrap_or(0);
        if free < self.options.min_free_bytes.saturating_add(expected) {
            return Err("insufficient disk headroom; old snapshots retained".into());
        }
        let extract_timer = crate::telemetry::PhaseTimer::new(&self.telemetry.build_phases[0]);
        let (generation, epoch, cluster_id, source, slot) = if let Some(sql) = &self.options.sql {
            let (generation, epoch) = reserved.ok_or("missing SQL build reservation")?;
            let identity = sql.identity.read().unwrap().clone();
            let source = tokio::time::timeout(
                Duration::from_secs(self.options.policy.sql_source_timeout_seconds),
                sql.load_source_limited(dataset, self.options.max_build_memory_bytes),
            )
            .await
            .map_err(|_| "SQL source timeout")??;
            (generation, epoch, identity, source, slot)
        } else {
            let (generation, identity) = self.reserve_local()?;
            let budget = self.options.max_build_memory_bytes;
            let source_policy = self.options.policy.clone();
            let (source, slot) = blocking_stage(slot, move || {
                SourceData::load_selected_with_policy(&data_dir, dataset, budget, &source_policy)
            })
            .await?;
            (generation, 1, identity, source?, slot)
        };
        drop(extract_timer);
        #[cfg(test)]
        {
            let pause = self.test_pause.lock().unwrap().clone();
            if let Some((id, entered, release)) = pause
                && dataset == Some(id)
            {
                entered.add_permits(1);
                release
                    .acquire()
                    .await
                    .map_err(|_| "test pause closed")?
                    .forget();
            }
        }
        let counts = source.counts()?;
        self.validate_counts(old.as_ref().map(|s| &s.manifest), dataset, &counts)?;
        let root = self.options.snapshot_root.clone();
        let previous = old.as_ref().map(|s| s.manifest.clone());
        let duplicates = self.options.duplicate_policy.clone();
        let build_timer = crate::telemetry::PhaseTimer::new(&self.telemetry.build_phases[1]);
        let allow_partial = true;
        let (store, permit) = blocking_stage(slot, move || {
            Store::build_selected(
                source,
                &root,
                generation,
                epoch,
                cluster_id,
                old.as_deref(),
                BuildSelection {
                    allow_partial,
                    dataset,
                    duplicates,
                },
            )
        })
        .await?;
        let mut store = store?;
        drop(build_timer);
        // Canonicalization/deduplication may shrink a source. Admission uses
        // validated output counts as well as raw extraction counts.
        self.validate_counts(previous.as_ref(), dataset, &store.counts())?;
        permit.wait_publication().await;
        let _publication = self.publication_gate.lock().await;
        let current = self.active_current();
        if let Some(current) = &current {
            store.replace_only(current, dataset)?;
            store.merge_newer(current)?;
        }
        if let Some(sql) = &self.options.sql {
            self.record_pending_publication(&store.manifest, generation)?;
            let _publish_timer = crate::telemetry::PhaseTimer::new(&self.telemetry.build_phases[2]);
            tokio::time::timeout(
                Duration::from_secs(self.options.policy.lease_check_timeout_seconds),
                sql.publish(&store.manifest, generation, epoch),
            )
            .await
            .map_err(|_| "SQL publication deadline exceeded; durable state will be reconciled")??;
        }
        let _activate_timer = crate::telemetry::PhaseTimer::new(&self.telemetry.build_phases[3]);
        store.persist_with_previous(
            self.root(),
            current.as_ref().map(|s| &s.manifest).or(previous.as_ref()),
        )?;
        self.activate_store(&store)?;
        if self.options.sql.is_some() {
            let _ = self.clear_pending_publications(&[generation]);
        }
        Ok(store)
    }
    fn validate_counts(
        &self,
        previous: Option<&Manifest>,
        dataset: Option<u32>,
        counts: &[usize],
    ) -> Result<(), String> {
        if counts.len() != crate::contracts::DATASET_COUNT {
            return Err("source binding count does not match generated registry".into());
        }
        for (index, id) in crate::contracts::DATASETS.iter().map(|d| d.id).enumerate() {
            if dataset.is_some_and(|chosen| chosen != id)
                || !self.options.policy.dataset_enabled(id)
            {
                continue;
            }
            let count = counts[index] as u64;
            if count < self.options.min_records.get(&id).copied().unwrap_or(0) {
                return Err(format!(
                    "dataset {id}: row count below configured minimum; prior snapshot retained"
                ));
            }
            if let Some(prior) = previous
                .and_then(|old| old.snapshots.iter().find(|m| m.dataset_id == id))
                .map(|m| m.record_count)
                && prior >= 1000
                && (count as f64) < prior as f64 * (1. - self.options.max_drop_fraction)
            {
                return Err(format!(
                    "dataset {id}: suspicious row-count drop; review source and configured policy"
                ));
            }
        }
        Ok(())
    }
    async fn bootstrap_available(
        &self,
        data_dir: PathBuf,
        identity: String,
    ) -> Result<Store, String> {
        let empty = Store::open_available_manifest(
            self.root(),
            Manifest {
                version: 3,
                cluster_id: identity,
                committed_unix_ms: snapshot::now_ms(),
                snapshots: vec![],
            },
        )?;
        let mut available = Arc::new(empty);
        for descriptor in crate::contracts::DATASETS
            .iter()
            .filter(|d| self.options.policy.dataset_enabled(d.id))
        {
            match self
                .build(
                    data_dir.clone(),
                    Some(available.clone()),
                    Some(descriptor.id),
                )
                .await
            {
                Ok(store) => available = Arc::new(store),
                Err(error) => *self.last_error.write().unwrap() = Some(error),
            }
        }
        let store = Arc::try_unwrap(available).map_err(|_| "unexpected shared bootstrap store")?;
        store.persist(self.root())?;
        self.observe_local_head(&store.manifest);
        Ok(store)
    }
    pub async fn catch_up(&self, manifest: Manifest) -> Result<Store, String> {
        let _timer = crate::telemetry::PhaseTimer::new(&self.telemetry.replication_duration);
        let result = self.catch_up_core(manifest, None, false).await;
        if result.is_ok() {
            self.telemetry
                .replication_success
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.telemetry
                .replication_failure
                .fetch_add(1, Ordering::Relaxed);
        }
        result
    }
    pub async fn catch_up_available(
        &self,
        manifest: Manifest,
        previous: Option<&Store>,
    ) -> Result<Store, String> {
        let _timer = crate::telemetry::PhaseTimer::new(&self.telemetry.replication_duration);
        let target = manifest.clone();
        let result = self.catch_up_core(manifest, previous, true).await;
        let complete = result.as_ref().is_ok_and(|store| {
            target
                .snapshots
                .iter()
                .filter(|m| self.options.policy.dataset_enabled(m.dataset_id))
                .all(|m| {
                    store
                        .snapshot(m.dataset_id)
                        .is_some_and(|s| s.meta.generation >= m.generation)
                })
        });
        if complete {
            self.telemetry
                .replication_success
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.telemetry
                .replication_failure
                .fetch_add(1, Ordering::Relaxed);
        }
        result
    }
    async fn catch_up_core(
        &self,
        manifest: Manifest,
        previous: Option<&Store>,
        allow_partial: bool,
    ) -> Result<Store, String> {
        let _files = self.maintenance_gate.clone().read_owned().await;
        if allow_partial {
            manifest.validate_authority()?;
        } else {
            manifest.validate()?;
        }
        if previous.is_some_and(|old| old.manifest.cluster_id != manifest.cluster_id) {
            return Err("cannot catch up from another cluster".into());
        }
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_millis(
                self.options.policy.peer_connect_timeout_ms,
            ))
            .timeout(Duration::from_secs(
                self.options.policy.peer_download_timeout_seconds,
            ))
            .build()
            .map_err(|e| e.to_string())?;
        let mut peers = self.options.peers.clone();
        if let Some(sql) = &self.options.sql
            && let Some(url) = sql.leader_url.read().unwrap().clone()
            && !peers.contains(&url)
        {
            peers.insert(0, url);
        }
        for meta in &manifest.snapshots {
            if allow_partial && !self.options.policy.dataset_enabled(meta.dataset_id) {
                continue;
            }
            if previous
                .and_then(|old| old.snapshot(meta.dataset_id))
                .is_some_and(|old| old.meta == *meta)
            {
                continue;
            }
            if crate::snapshot::Snapshot::open(self.root(), meta.clone()).is_ok() {
                continue;
            }
            if snapshot::safe_path(self.root(), &meta.file)?.exists() {
                if allow_partial {
                    continue;
                }
                return Err(
                    "corrupt immutable generation needs a higher replacement generation".into(),
                );
            }
            let mut obtained = false;
            for peer in &peers {
                let url = format!(
                    "{}/v1/datasets/{}/snapshots/{}",
                    peer.trim_end_matches('/'),
                    meta.dataset_id,
                    meta.generation
                );
                let mut request = client.get(url);
                if let Some(token) = &self.options.replication_token {
                    request = request.bearer_auth(token);
                }
                let response = match request.send().await {
                    Ok(r) if r.status().is_success() => r,
                    _ => continue,
                };
                if response
                    .content_length()
                    .is_some_and(|n| n != meta.byte_length)
                {
                    continue;
                }
                // TempPath removes an uncommitted download even when this future is
                // cancelled between awaits. Ordinary error cleanup alone cannot do so.
                let (file, partial) = tempfile::Builder::new()
                    .prefix(&format!("{}.partial-", meta.file))
                    .tempfile_in(self.root())
                    .map_err(|e| e.to_string())?
                    .into_parts();
                let result = async {
                    // Reuse the already-created handle. A cancelled async open
                    // must not recreate the path after TempPath has removed it.
                    let mut file = tokio::fs::File::from_std(file);
                    let mut bytes = response.bytes_stream();
                    let mut total = 0_u64;
                    while let Some(chunk) = bytes.try_next().await.map_err(|e| e.to_string())? {
                        self.telemetry
                            .replication_received
                            .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                        total = total
                            .checked_add(chunk.len() as u64)
                            .ok_or("download overflow")?;
                        if total > meta.byte_length {
                            return Err("download exceeded catalogue length".into());
                        }
                        file.write_all(&chunk).await.map_err(|e| e.to_string())?;
                    }
                    if total != meta.byte_length {
                        return Err("incomplete download".into());
                    }
                    file.flush().await.map_err(|e| e.to_string())?;
                    file.sync_all().await.map_err(|e| e.to_string())?;
                    drop(file);
                    let mut candidate = meta.clone();
                    candidate.file = partial.file_name().unwrap().to_string_lossy().into_owned();
                    crate::snapshot::Snapshot::open(self.root(), candidate)?;
                    tokio::fs::rename(&partial, snapshot::safe_path(self.root(), &meta.file)?)
                        .await
                        .map_err(|e| e.to_string())?;
                    Ok::<_, String>(())
                }
                .await;
                if result.is_ok() {
                    obtained = true;
                    break;
                }
                let _ = tokio::fs::remove_file(&partial).await;
            }
            if !obtained {
                if allow_partial {
                    continue;
                }
                return Err(format!(
                    "no validated peer copy for dataset {} generation {}",
                    meta.dataset_id, meta.generation
                ));
            }
        }
        let mut store = if allow_partial {
            Store::open_available_with_previous(self.root(), &manifest, previous, |id| {
                self.options.policy.dataset_enabled(id)
            })?
        } else {
            Store::open_manifest(self.root(), manifest)?
        };
        let _publication = self.publication_gate.lock().await;
        let current = self.active_current();
        if let Some(current) = &current {
            store.merge_newer(current)?;
        }
        store.persist_with_previous(
            self.root(),
            current
                .as_ref()
                .map(|s| &s.manifest)
                .or(previous.map(|s| &s.manifest)),
        )?;
        self.activate_store(&store)?;
        Ok(store)
    }
    pub(crate) fn bind_store(&self, store: &Arc<RwLock<Arc<Store>>>) {
        *self.active_store.write().unwrap() = Arc::downgrade(store);
    }
    fn active_current(&self) -> Option<Arc<Store>> {
        self.active_store
            .read()
            .unwrap()
            .upgrade()
            .map(|store| store.read().unwrap().clone())
    }
    // Caller owns publication_gate. Persistence and installation have no await
    // between them, so an older returned candidate cannot later replace the head.
    fn activate_store(&self, candidate: &Store) -> Result<(), String> {
        if let Some(active) = self.active_store.read().unwrap().upgrade() {
            let mut current = active.write().unwrap();
            for (index, descriptor) in crate::contracts::DATASETS.iter().enumerate() {
                let before = current.snapshot(descriptor.id).map(|s| s.meta.generation);
                let after = candidate.snapshot(descriptor.id).map(|s| s.meta.generation);
                if before.is_some_and(|b| after.is_none_or(|a| a < b)) {
                    return Err("activation would regress a dataset".into());
                }
                if after.is_some() && after != before {
                    self.telemetry.dataset_activations[index].fetch_add(1, Ordering::Relaxed);
                }
            }
            *current = Arc::new(candidate.clone());
        }
        self.observe_local_head(&candidate.manifest);
        Ok(())
    }
    pub fn cleanup(&self, current: &Store) {
        let Ok(_maintenance) = self.maintenance_gate.try_write() else {
            return;
        };
        if self.build_scheduler.usage().0 != 0 {
            return;
        }
        self.cleanup_locked(current);
    }
    fn cleanup_locked(&self, current: &Store) {
        let mut keep: std::collections::HashSet<String> = current
            .manifest
            .snapshots
            .iter()
            .map(|m| m.file.clone())
            .collect();
        match self.pending_publications() {
            Ok(pending) => keep.extend(
                pending
                    .into_iter()
                    .flat_map(|m| m.snapshots.into_iter().map(|s| s.file)),
            ),
            Err(_) => {
                *self.retention_status.write().unwrap() =
                    json!({"state":"blocked","error_code":"invalid_publication_journal"});
                return;
            }
        }
        if let Some(sql) = &self.options.sql
            && let Some(head) = sql.latest.read().unwrap().as_ref()
        {
            keep.extend(head.snapshots.iter().map(|m| m.file.clone()));
        }
        self.keep_generation_count(&mut keep);
        for name in snapshot::schema_fallback_names() {
            if let Ok(file) = File::open(self.root().join(name))
                && let Ok(manifest) = serde_json::from_reader::<_, Manifest>(file)
            {
                keep.extend(manifest.snapshots.into_iter().map(|m| m.file));
            }
        }
        if let Ok(file) = File::open(self.root().join("previous.json"))
            && let Ok(previous) = serde_json::from_reader::<_, Manifest>(file)
        {
            keep.extend(previous.snapshots.into_iter().map(|m| m.file));
        }
        if let Ok(file) = File::open(self.root().join("fallback.json"))
            && let Ok(fallback) = serde_json::from_reader::<_, Manifest>(file)
        {
            keep.extend(fallback.snapshots.into_iter().map(|m| m.file));
        }
        if let Ok(entries) = fs::read_dir(self.root()) {
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().into_owned();
                if keep.contains(&name) || !name.contains(".snapshot") {
                    continue;
                }
                let eligible = entry
                    .metadata()
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|m| m.elapsed().ok())
                    .is_some_and(|age| {
                        age.as_secs()
                            >= self.options.policy.retention_seconds(
                                name.split('-')
                                    .next()
                                    .and_then(|id| id.parse().ok())
                                    .unwrap_or(0),
                                self.options.retention_seconds,
                            )
                    });
                if eligible {
                    match fs::remove_file(&path) {
                        Ok(()) => {
                            self.telemetry
                                .cleanup_deleted
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        Err(error) => {
                            self.telemetry
                                .cleanup_deferred
                                .fetch_add(1, Ordering::Relaxed);
                            tracing::warn!(file=%name,error=%error,"snapshot cleanup deferred");
                        }
                    }
                }
            }
        }
    }
}
#[cfg(test)]
#[path = "concurrency_tests.rs"]
mod concurrency_tests;
#[path = "retention.rs"]
mod retention;
impl AppState {
    fn install_store(&self, store: Store) {
        let mut current = self.store.write().unwrap();
        for (index, descriptor) in crate::contracts::DATASETS.iter().enumerate() {
            let previous = current.snapshot(descriptor.id).map(|s| s.meta.generation);
            let next = store.snapshot(descriptor.id).map(|s| s.meta.generation);
            if next.is_some() && next != previous {
                self.runtime.telemetry.dataset_activations[index].fetch_add(1, Ordering::Relaxed);
            }
        }
        *current = Arc::new(store);
    }
    pub async fn configured(
        data_dir: PathBuf,
        admin_token: Option<String>,
        runtime: Arc<Runtime>,
    ) -> Result<Self, String> {
        if let Some(sql) = &runtime.options.sql {
            match tokio::time::timeout(
                Duration::from_secs(runtime.options.policy.lease_check_timeout_seconds),
                sql.lease(),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => *runtime.last_error.write().unwrap() = Some(error),
                Err(_) => {
                    *runtime.last_error.write().unwrap() =
                        Some("initial SQL authority deadline exceeded".into())
                }
            }
        }
        runtime.ensure_lease_worker();
        let recovered = Store::recover_available_for(runtime.root(), |id| {
            runtime.options.policy.dataset_enabled(id)
        });
        let store = match recovered {
            Ok(store) => store,
            Err(_) => {
                if let Some(sql) = &runtime.options.sql {
                    let identity = sql.identity.read().unwrap().clone();
                    let head = sql.latest.read().unwrap().clone();
                    if identity.is_empty() {
                        Store::uninitialized()
                    } else if let Some(head) = head {
                        let store = Store::open_available_with_previous(
                            runtime.root(),
                            &head,
                            None,
                            |id| runtime.options.policy.dataset_enabled(id),
                        )?;
                        store.persist(runtime.root())?;
                        store
                    } else if !sql.is_leader.load(Ordering::Acquire) {
                        let store = Store::open_available_manifest(
                            runtime.root(),
                            Manifest {
                                version: 3,
                                cluster_id: identity,
                                committed_unix_ms: snapshot::now_ms(),
                                snapshots: vec![],
                            },
                        )?;
                        store.persist(runtime.root())?;
                        store
                    } else {
                        match runtime.build(data_dir.clone(), None, None).await {
                            Ok(store) => store,
                            Err(error) => {
                                *runtime.last_error.write().unwrap() = Some(error);
                                let identity = sql.identity.read().unwrap().clone();
                                runtime
                                    .bootstrap_available(data_dir.clone(), identity)
                                    .await?
                            }
                        }
                    }
                } else {
                    match runtime.build(data_dir.clone(), None, None).await {
                        Ok(store) => store,
                        Err(error) => {
                            *runtime.last_error.write().unwrap() = Some(error);
                            let (_, identity) = runtime.reserve_local()?;
                            let empty = Store::open_available_manifest(
                                runtime.root(),
                                Manifest {
                                    version: 3,
                                    cluster_id: identity,
                                    committed_unix_ms: snapshot::now_ms(),
                                    snapshots: vec![],
                                },
                            )?;
                            let mut available = Arc::new(empty);
                            for descriptor in crate::contracts::DATASETS
                                .iter()
                                .filter(|d| runtime.options.policy.dataset_enabled(d.id))
                            {
                                match runtime
                                    .build(
                                        data_dir.clone(),
                                        Some(available.clone()),
                                        Some(descriptor.id),
                                    )
                                    .await
                                {
                                    Ok(store) => available = Arc::new(store),
                                    Err(error) => {
                                        *runtime.last_error.write().unwrap() = Some(error)
                                    }
                                }
                            }
                            let store = Arc::try_unwrap(available)
                                .map_err(|_| "unexpected shared bootstrap store")?;
                            store.persist(runtime.root())?;
                            runtime.observe_local_head(&store.manifest);
                            store
                        }
                    }
                }
            }
        };
        if let Some(sql) = &runtime.options.sql {
            let identity = sql.identity.read().unwrap().clone();
            if !identity.is_empty() && identity != store.manifest.cluster_id {
                return Err(
                    "SQL cluster identity differs from local snapshots; explicit reset required"
                        .into(),
                );
            }
        }
        if runtime.options.sql.is_none() {
            let previous = runtime.local_head.read().unwrap().clone();
            if previous
                .as_ref()
                .is_none_or(|m| m.snapshots.len() != store.manifest.snapshots.len())
            {
                store.persist_with_previous(runtime.root(), previous.as_ref())?;
            }
            runtime.observe_local_head(&store.manifest);
        }
        let active = Arc::new(RwLock::new(Arc::new(store)));
        runtime.bind_store(&active);
        Ok(Self {
            store: active,
            data_dir,
            admin_token: admin_token.map(Arc::from),
            reload_lock: Arc::new(tokio::sync::Mutex::new(())),
            runtime,
        })
    }
    pub async fn rebuild(&self, dataset: Option<u32>) -> Result<u64, String> {
        self.runtime.bind_store(&self.store);
        let result = self
            .runtime
            .build(self.data_dir.clone(), Some(self.current()), dataset)
            .await;
        match result {
            Ok(store) => {
                let generation = dataset
                    .and_then(|id| store.snapshot(id))
                    .map(|s| s.meta.generation)
                    .unwrap_or(store.generation);
                *self.runtime.last_error.write().unwrap() = None;
                self.runtime.cleanup(&self.current());
                Ok(generation)
            }
            Err(e) => {
                *self.runtime.last_error.write().unwrap() = Some(e.clone());
                Err(e)
            }
        }
    }
    pub fn start_workers(&self) {
        self.runtime.start_maintenance_worker();
        if self.runtime.options.sql.is_none() {
            let incarnation = uuid::Uuid::new_v4();
            let store = self.current();
            for descriptor in crate::contracts::DATASETS.iter().filter(|d| {
                self.runtime.options.policy.dataset_enabled(d.id) && store.snapshot(d.id).is_none()
            }) {
                if let Err(error) = self.local_intent(
                    "recovery",
                    &format!("{incarnation}-{}", descriptor.id),
                    descriptor.id,
                    "reload",
                ) {
                    tracing::warn!(dataset=descriptor.id,status=%error.0,"could not enqueue dataset recovery");
                }
            }
        }
        if self.runtime.options.policy.peer_metadata_poll_seconds > 0 {
            let runtime = self.runtime.clone();
            tokio::spawn(async move {
                let mut timer = tokio::time::interval(Duration::from_secs(
                    runtime.options.policy.peer_metadata_poll_seconds,
                ));
                timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    timer.tick().await;
                    runtime.refresh_peer_availability().await;
                }
            });
        }
        if self.runtime.options.sql.is_none() {
            let state = self.clone();
            tokio::spawn(async move {
                let mut retries =
                    std::collections::BTreeMap::<u32, crate::policy::RetryState>::new();
                let mut interval = tokio::time::interval(Duration::from_secs(
                    state.runtime.options.policy.metadata_poll_seconds,
                ));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    interval.tick().await;
                    {
                        let _publication = state.runtime.publication_gate.lock().await;
                        if let Ok(raw) =
                            tokio::fs::read_to_string(state.runtime.root().join("active.json"))
                                .await
                            && let Ok(head) = serde_json::from_str::<Manifest>(&raw)
                            && head.cluster_id == state.current().manifest.cluster_id
                        {
                            state.runtime.observe_local_head(&head);
                        }
                    }
                    let pending = match state.local_operations() {
                        Ok(pending) => pending,
                        Err(error) => {
                            *state.runtime.last_error.write().unwrap() = Some(error);
                            continue;
                        }
                    };
                    let ready: std::collections::BTreeSet<u32> =
                        pending
                            .iter()
                            .filter(|o| {
                                o["state"] != "active"
                                    && state.runtime.options.policy.dataset_enabled(
                                        o["dataset_id"].as_u64().unwrap_or(0) as u32,
                                    )
                                    && retries
                                        .get(&(o["dataset_id"].as_u64().unwrap_or(0) as u32))
                                        .is_none_or(|r| r.ready())
                            })
                            .filter_map(|o| o["dataset_id"].as_u64().map(|id| id as u32))
                            .collect();
                    let jobs: Vec<_> = ready
                        .into_iter()
                        .map(|id| {
                            let ids: Vec<String> = pending
                                .iter()
                                .filter(|o| {
                                    o["dataset_id"].as_u64() == Some(id as u64)
                                        && o["state"] != "active"
                                })
                                .filter_map(|o| o["operation_id"].as_str().map(String::from))
                                .collect();
                            (id, ids)
                        })
                        .collect();
                    let mut work = futures_util::stream::iter(jobs)
                        .map(|(id, ids)| {
                            let state = state.clone();
                            async move {
                                let result = match state.start_local_attempt(&ids) {
                                    Ok(()) => state.rebuild(Some(id)).await,
                                    Err(error) => Err(error),
                                };
                                let success = result.is_ok();
                                if let Err(error) = state.finish_local(&ids, result) {
                                    *state.runtime.last_error.write().unwrap() = Some(error);
                                }
                                (id, success)
                            }
                        })
                        .buffer_unordered(state.runtime.options.policy.max_concurrent_builds);
                    while let Some((id, success)) = work.next().await {
                        retries
                            .entry(id)
                            .or_default()
                            .record(success, &state.runtime.options.policy);
                    }
                }
            });
        }
        if self.runtime.options.sql.is_some() {
            self.runtime.ensure_lease_worker();
            let state = self.clone();
            let sql = self.runtime.options.sql.clone().unwrap();
            tokio::spawn(async move {
                let mut retries =
                    std::collections::BTreeMap::<u32, crate::policy::RetryState>::new();
                let mut interval = tokio::time::interval(Duration::from_secs(
                    state.runtime.options.policy.metadata_poll_seconds,
                ));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    interval.tick().await;
                    if state.current().manifest.cluster_id.is_empty() {
                        let identity = sql.identity.read().unwrap().clone();
                        if identity.is_empty() {
                            continue;
                        }
                        let Ok(_guard) = state.reload_lock.try_lock() else {
                            continue;
                        };
                        let _files = state.runtime.maintenance_gate.clone().read_owned().await;
                        let head = sql.latest.read().unwrap().clone().unwrap_or(Manifest {
                            version: 3,
                            cluster_id: identity.clone(),
                            committed_unix_ms: snapshot::now_ms(),
                            snapshots: vec![],
                        });
                        if head.cluster_id != identity {
                            continue;
                        }
                        let adoption = if head.snapshots.is_empty() {
                            Store::open_available_manifest(state.runtime.root(), head)
                        } else {
                            Store::open_available_with_previous(
                                state.runtime.root(),
                                &head,
                                None,
                                |id| state.runtime.options.policy.dataset_enabled(id),
                            )
                        };
                        let _publication = state.runtime.publication_gate.lock().await;
                        match adoption.and_then(|mut store| {
                            store.merge_newer(&state.current())?;
                            store.persist(state.runtime.root())?;
                            Ok(store)
                        }) {
                            Ok(store) => state.install_store(store),
                            Err(error) => {
                                *state.runtime.last_error.write().unwrap() = Some(error);
                                continue;
                            }
                        }
                    }
                    let latest = sql.latest.read().unwrap().clone();
                    if let Some(manifest) = latest.clone() {
                        let old = state.current();
                        let newer = manifest.snapshots.iter().any(|m| {
                            state.runtime.options.policy.dataset_enabled(m.dataset_id)
                                && old
                                    .snapshot(m.dataset_id)
                                    .map(|s| s.meta.generation)
                                    .unwrap_or(0)
                                    < m.generation
                        });
                        let safe = manifest.cluster_id == old.manifest.cluster_id
                            && manifest.snapshots.iter().all(|m| {
                                old.snapshot(m.dataset_id)
                                    .map(|s| s.meta.generation)
                                    .unwrap_or(0)
                                    <= m.generation
                            });
                        if newer
                            && safe
                            && retries.entry(0).or_default().ready()
                            && let Ok(_guard) = state.reload_lock.try_lock()
                        {
                            match state
                                .runtime
                                .catch_up_available(manifest.clone(), Some(&old))
                                .await
                            {
                                Ok(store) => {
                                    let complete = manifest
                                        .snapshots
                                        .iter()
                                        .filter(|m| {
                                            state
                                                .runtime
                                                .options
                                                .policy
                                                .dataset_enabled(m.dataset_id)
                                        })
                                        .all(|m| {
                                            store
                                                .snapshot(m.dataset_id)
                                                .is_some_and(|s| s.meta.generation >= m.generation)
                                        });
                                    retries
                                        .entry(0)
                                        .or_default()
                                        .record(complete, &state.runtime.options.policy);
                                }
                                Err(error) => {
                                    retries
                                        .entry(0)
                                        .or_default()
                                        .record(false, &state.runtime.options.policy);
                                    *state.runtime.last_error.write().unwrap() = Some(error);
                                }
                            }
                        }
                    }
                    if sql.is_leader.load(Ordering::Acquire) {
                        let mut pending = std::collections::BTreeSet::new();
                        if let Ok(Ok(requested)) = tokio::time::timeout(
                            Duration::from_secs(
                                state.runtime.options.policy.lease_check_timeout_seconds,
                            ),
                            sql.pending(),
                        )
                        .await
                        {
                            pending.extend(requested);
                        }
                        let current = state.current();
                        for descriptor in crate::contracts::DATASETS {
                            let active = current.snapshot(descriptor.id).map(|s| s.meta.generation);
                            let committed = latest
                                .as_ref()
                                .and_then(|m| {
                                    m.snapshots.iter().find(|s| s.dataset_id == descriptor.id)
                                })
                                .map(|m| m.generation);
                            if active.is_none()
                                || committed.is_some_and(|g| active.is_some_and(|a| a < g))
                            {
                                pending.insert(descriptor.id);
                            }
                        }
                        let ready: Vec<_> = pending
                            .into_iter()
                            .filter(|id| {
                                state.runtime.options.policy.dataset_enabled(*id)
                                    && retries.entry(*id).or_default().ready()
                            })
                            .collect();
                        let mut work = futures_util::stream::iter(ready)
                            .map(|dataset| {
                                let state = state.clone();
                                async move { (dataset, state.rebuild(Some(dataset)).await) }
                            })
                            .buffer_unordered(state.runtime.options.policy.max_concurrent_builds);
                        while let Some((dataset, result)) = work.next().await {
                            retries
                                .entry(dataset)
                                .or_default()
                                .record(result.is_ok(), &state.runtime.options.policy);
                        }
                    }
                }
            });
        }
        for dataset in crate::contracts::DATASETS.iter().map(|d| d.id) {
            if !self.runtime.options.policy.dataset_enabled(dataset) {
                continue;
            }
            let seconds = self
                .runtime
                .options
                .refresh_policy
                .get(&dataset)
                .copied()
                .unwrap_or(self.runtime.options.refresh_seconds);
            if seconds == 0 {
                continue;
            }
            let state = self.clone();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(seconds));
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                interval.tick().await;
                loop {
                    interval.tick().await;
                    let seed = uuid::Uuid::new_v4().as_u128() as u64;
                    tokio::time::sleep(state.runtime.options.policy.jitter(seed)).await;
                    if state
                        .runtime
                        .options
                        .sql
                        .as_ref()
                        .is_none_or(|s| s.is_leader.load(Ordering::Acquire))
                    {
                        if let Some(sql) = &state.runtime.options.sql {
                            let key = format!(
                                "schedule-{dataset}-{}",
                                snapshot::now_ms() / seconds.max(1) / 1000
                            );
                            let _ = sql
                                .apply("scheduler", &key, dataset, "reload", &json!({}))
                                .await;
                        } else {
                            let key = format!(
                                "schedule-{dataset}-{}",
                                snapshot::now_ms() / seconds.max(1) / 1000
                            );
                            let _ = state.local_intent("scheduler", &key, dataset, "reload");
                        }
                    }
                }
            });
        }
    }
    pub fn local_operations(&self) -> Result<Vec<Value>, String> {
        let _guard = self.runtime.local_ops_lock.lock().unwrap();
        self.read_local_operations()
    }
    fn read_local_operations(&self) -> Result<Vec<Value>, String> {
        match std::fs::File::open(self.runtime.root().join("operations.json")) {
            Ok(file) => serde_json::from_reader(file)
                .map_err(|_| "local operation history is invalid".into()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(_) => Err("local operation history is unavailable".into()),
        }
    }
    pub fn local_intent(
        &self,
        caller: &str,
        key: &str,
        dataset: u32,
        action: &str,
    ) -> Result<Value, crate::api::ApiError> {
        use sha2::Digest;
        let fingerprint = hex::encode(sha2::Sha256::digest(format!("{dataset}:{action}")));
        let _guard = self.runtime.local_ops_lock.lock().unwrap();
        let mut operations = self.read_local_operations().map_err(|_| {
            crate::api::error(
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "operation history unavailable",
            )
        })?;
        if let Some(previous) = operations
            .iter()
            .find(|o| o["caller"] == caller && o["key"] == key)
        {
            if previous["fingerprint"] != fingerprint {
                return Err(crate::api::error(
                    axum::http::StatusCode::CONFLICT,
                    "idempotency key conflict",
                ));
            }
            return Ok(previous.clone());
        }
        let operation = json!({"operation_id":uuid::Uuid::new_v4().to_string(),"caller":caller,"key":key,"fingerprint":fingerprint,"dataset_id":dataset,"action":action,"state":"pending","created_unix_ms":snapshot::now_ms()});
        operations.push(operation.clone());
        snapshot::atomic_json(&self.runtime.root().join("operations.json"), &operations).map_err(
            |_| {
                crate::api::error(
                    axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                    "intent could not be persisted",
                )
            },
        )?;
        Ok(operation)
    }
    fn start_local_attempt(&self, ids: &[String]) -> Result<(), String> {
        let _guard = self.runtime.local_ops_lock.lock().unwrap();
        let mut operations = self.read_local_operations()?;
        for operation in &mut operations {
            if operation["operation_id"]
                .as_str()
                .is_some_and(|id| ids.iter().any(|s| s == id))
            {
                operation["state"] = json!("building");
                operation["attempt_count"] = json!(
                    operation["attempt_count"]
                        .as_u64()
                        .unwrap_or(0)
                        .saturating_add(1)
                );
                operation["attempt_started_unix_ms"] = json!(snapshot::now_ms());
                operation["attempt_completed_unix_ms"] = Value::Null;
                operation["error_code"] = Value::Null;
            }
        }
        snapshot::atomic_json(&self.runtime.root().join("operations.json"), &operations)
    }
    fn finish_local(&self, ids: &[String], result: Result<u64, String>) -> Result<(), String> {
        let _guard = self.runtime.local_ops_lock.lock().unwrap();
        let mut operations = self.read_local_operations()?;
        for o in &mut operations {
            if o["operation_id"]
                .as_str()
                .is_some_and(|id| ids.iter().any(|s| s == id))
            {
                match &result {
                    Ok(g) => {
                        o["state"] = json!("active");
                        o["generation"] = json!(g);
                        o["error"] = Value::Null;
                        o["error_code"] = Value::Null;
                    }
                    Err(_) => {
                        o["state"] = json!("failed-retrying");
                        o["error"] = Value::Null;
                        o["error_code"] = json!("build_failed");
                    }
                }
                o["attempt_completed_unix_ms"] = json!(snapshot::now_ms());
            }
        }
        snapshot::atomic_json(&self.runtime.root().join("operations.json"), &operations)
    }
    pub fn local_operation(
        &self,
        id: uuid::Uuid,
        caller: &str,
        admin: bool,
    ) -> Result<Value, crate::api::ApiError> {
        self.local_operations()
            .map_err(|_| {
                crate::api::error(
                    axum::http::StatusCode::SERVICE_UNAVAILABLE,
                    "operation history unavailable",
                )
            })?
            .into_iter()
            .find(|o| o["operation_id"] == id.to_string() && (admin || o["caller"] == caller))
            .ok_or_else(|| {
                crate::api::error(axum::http::StatusCode::NOT_FOUND, "operation not found")
            })
    }
}

fn recover_local_attempts(root: &std::path::Path) -> Result<(), String> {
    let path = root.join("operations.json");
    let file = match File::open(&path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err("local operation history could not be opened".into()),
    };
    let mut operations: Vec<Value> = serde_json::from_reader(file).map_err(
        |_| "local operation history is invalid; refusing to discard idempotency records",
    )?;
    let mut changed = false;
    for operation in &mut operations {
        if operation["state"] == "building" {
            operation["state"] = json!("failed-retrying");
            operation["error_code"] = json!("process_restarted");
            operation["attempt_completed_unix_ms"] = json!(snapshot::now_ms());
            changed = true;
        }
    }
    if changed {
        snapshot::atomic_json(&path, &operations)?;
    }
    Ok(())
}

#[cfg(test)]
mod intent_tests {
    use super::*;
    #[tokio::test]
    async fn cancelled_worker_retains_dataset_and_memory_reservations_until_it_exits() {
        let scheduler = crate::build_scheduler::BuildScheduler::new(2, 100).unwrap();
        let permit = scheduler.try_acquire(vec![1], 60).unwrap();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (resume, wait) = std::sync::mpsc::channel();
        let task = tokio::spawn(blocking_stage(permit, move || {
            let _ = entered.send(());
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
        }));
        tokio::time::timeout(Duration::from_secs(2), started)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(matches!(task.await, Err(error) if error.is_cancelled()));
        assert!(
            scheduler.try_acquire(vec![1], 1).is_err(),
            "same cache must remain exclusively owned"
        );
        assert!(
            scheduler.try_acquire(vec![2], 41).is_err(),
            "cancelled caller must not release live worker memory"
        );
        let other = scheduler.try_acquire(vec![2], 40).unwrap();
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if scheduler.try_acquire(vec![1], 60).is_ok() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        drop(other);
        assert!(scheduler.try_acquire(vec![1, 2, 3], 100).is_ok());
    }
    #[tokio::test]
    async fn cancelled_blocking_stage_retains_permit_until_actual_work_finishes() {
        let slots = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = slots.clone().acquire_owned().await.unwrap();
        let (entered, started) = tokio::sync::oneshot::channel();
        let (resume, wait) = std::sync::mpsc::channel();
        let task = tokio::spawn(blocking_stage(permit, move || {
            let _ = entered.send(());
            wait.recv_timeout(Duration::from_secs(5)).unwrap();
            42
        }));
        tokio::time::timeout(Duration::from_secs(2), started)
            .await
            .unwrap()
            .unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(
            slots.available_permits(),
            0,
            "cancelled caller must not admit another reader while blocking work is alive"
        );
        resume.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            while slots.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(slots.available_permits(), 1);
    }
    #[test]
    fn peer_base_urls_reject_embedded_credentials_queries_fragments_and_non_http_schemes() {
        assert!(valid_peer_url("https://cache.example/cluster/"));
        assert!(valid_peer_url("http://127.0.0.1:7196"));
        for url in [
            "file:///cache",
            "https://user:secret@cache.example",
            "https://cache.example/?token=x",
            "https://cache.example/#fragment",
            "not a URL",
        ] {
            assert!(!valid_peer_url(url));
        }
    }
    #[tokio::test]
    async fn local_attempts_are_durable_scoped_and_recovered_without_satisfying_newer_intent() {
        let state =
            AppState::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data"), None).unwrap();
        let first = state.local_intent("test", "one", 1, "reload").unwrap();
        let ids = vec![first["operation_id"].as_str().unwrap().to_owned()];
        state.start_local_attempt(&ids).unwrap();
        let newer = state.local_intent("test", "two", 1, "reload").unwrap();
        assert_eq!(state.local_operations().unwrap()[0]["state"], "building");
        recover_local_attempts(state.runtime.root()).unwrap();
        let operations = state.local_operations().unwrap();
        assert_eq!(operations[0]["state"], "failed-retrying");
        assert_eq!(operations[0]["error_code"], "process_restarted");
        assert_eq!(operations[1]["state"], "pending");
        state.start_local_attempt(&ids).unwrap();
        state
            .finish_local(&ids, Err("sensitive key must not be persisted".into()))
            .unwrap();
        let raw = std::fs::read_to_string(state.runtime.root().join("operations.json")).unwrap();
        assert!(!raw.contains("sensitive key"));
        assert_eq!(state.local_operations().unwrap()[0]["attempt_count"], 2);
        state.finish_local(&ids, Ok(42)).unwrap();
        let operations = state.local_operations().unwrap();
        assert_eq!(operations[0]["state"], "active");
        assert_eq!(operations[1]["operation_id"], newer["operation_id"]);
        assert_eq!(operations[1]["state"], "pending");
        std::fs::write(state.runtime.root().join("operations.json"), b"broken").unwrap();
        assert!(recover_local_attempts(state.runtime.root()).is_err());
        assert!(state.local_intent("test", "one", 1, "reload").is_err());
        assert_eq!(
            std::fs::read(state.runtime.root().join("operations.json")).unwrap(),
            b"broken"
        );
    }
}
