use crate::{
    contracts::LookupOperation,
    snapshot::{self, Manifest, Snapshot},
};
use serde::{Deserialize, Serialize};
use std::{fs::File, io::BufReader, path::Path, sync::Arc};

const EARTH_RADIUS_METRES: f64 = 6_371_008.8;
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DuplicatePolicy {
    #[default]
    Reject,
    Deduplicate,
}
#[derive(Default)]
pub struct BuildSelection {
    pub allow_partial: bool,
    pub dataset: Option<u32>,
    pub duplicates: std::collections::BTreeMap<u32, DuplicatePolicy>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpatialKey {
    pub latitude: f64,
    pub longitude: f64,
    pub accurate: bool,
}
pub struct SourceData {
    pub source_read_unix_ms: u64,
    pub rows: std::collections::BTreeMap<u32, SourceRows>,
}
pub enum SourceRows {
    Int64Set(Vec<i64>),
    GuidSet(Vec<uuid::Uuid>),
    StringSet(Vec<crate::string_key::SourceKey>),
    SpatialSet(Vec<SpatialKey>),
    FixedMap(crate::source_map::FixedMapRows),
}
impl SourceRows {
    pub fn len(&self) -> usize {
        match self {
            Self::Int64Set(rows) => rows.len(),
            Self::GuidSet(rows) => rows.len(),
            Self::StringSet(rows) => rows.len(),
            Self::SpatialSet(rows) => rows.len(),
            Self::FixedMap(rows) => rows.len(),
        }
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn capacity_bytes(&self) -> usize {
        match self {
            Self::Int64Set(rows) => rows.capacity() * std::mem::size_of::<i64>(),
            Self::GuidSet(rows) => rows.capacity() * 16,
            Self::StringSet(rows) => {
                rows.capacity() * std::mem::size_of::<crate::string_key::SourceKey>()
            }
            Self::SpatialSet(rows) => rows.capacity() * std::mem::size_of::<SpatialKey>(),
            Self::FixedMap(rows) => rows.capacity_bytes(),
        }
    }
}
#[derive(Clone)]
pub struct Store {
    pub snapshots: Vec<Arc<Snapshot>>,
    slots: [Option<usize>; 32],
    pub manifest: Manifest,
    pub generation: u64,
    pub loaded_unix_ms: u128,
    _temporary: Option<Arc<tempfile::TempDir>>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum LookupStatus {
    Found,
    NotFound,
    InvalidKey,
    DatasetUnavailable,
    SchemaMismatch,
    NotAuthorised,
    Failed,
}
#[derive(Debug, Clone, Serialize)]
pub struct LookupResult {
    pub dataset_id: u32,
    pub generation: u64,
    pub status: LookupStatus,
    pub value: Option<crate::contracts::FixedValue>,
    pub error: Option<String>,
    #[serde(default)]
    pub stale: bool,
    #[serde(default)]
    pub freshness_unknown: bool,
    #[serde(default)]
    pub source_read_unix_ms: Option<u64>,
    #[serde(default)]
    pub snapshot_created_unix_ms: Option<u64>,
}
// Decode values using the dataset identity rather than an untagged union's first
// matching record. Different datasets may legitimately have identical shapes.
fn unknown_freshness() -> bool {
    true
}
impl<'de> Deserialize<'de> for LookupResult {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct Wire {
            dataset_id: u32,
            generation: u64,
            status: LookupStatus,
            value: Option<serde_json::Value>,
            error: Option<String>,
            #[serde(default)]
            stale: bool,
            #[serde(default = "unknown_freshness")]
            freshness_unknown: bool,
            #[serde(default)]
            source_read_unix_ms: Option<u64>,
            #[serde(default)]
            snapshot_created_unix_ms: Option<u64>,
        }
        let wire = Wire::deserialize(deserializer)?;
        let value = wire
            .value
            .map(|v| crate::contracts::parse_fixed_value(wire.dataset_id, v))
            .transpose()
            .map_err(serde::de::Error::custom)?;
        Ok(Self {
            dataset_id: wire.dataset_id,
            generation: wire.generation,
            status: wire.status,
            value,
            error: wire.error,
            stale: wire.stale,
            freshness_unknown: wire.freshness_unknown,
            source_read_unix_ms: wire.source_read_unix_ms,
            snapshot_created_unix_ms: wire.snapshot_created_unix_ms,
        })
    }
}
fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
    serde_json::from_reader(BufReader::new(
        File::open(path).map_err(|e| format!("{}: {e}", path.display()))?,
    ))
    .map_err(|e| {
        format!(
            "{}: invalid JSON at line {}, column {}",
            path.display(),
            e.line(),
            e.column()
        )
    })
}
impl SourceData {
    pub fn counts(&self) -> Result<Vec<usize>, String> {
        if self
            .rows
            .keys()
            .any(|id| crate::contracts::dataset(*id).is_none())
        {
            return Err("unregistered source dataset".into());
        }
        Ok(crate::contracts::DATASETS
            .iter()
            .map(|d| self.rows.get(&d.id).map(SourceRows::len).unwrap_or(0))
            .collect())
    }
    pub fn load(root: &Path) -> Result<Self, String> {
        Self::load_selected(root, None)
    }
    pub fn load_selected(root: &Path, dataset: Option<u32>) -> Result<Self, String> {
        Self::load_selected_limited(root, dataset, 2147483648)
    }
    pub fn load_selected_limited(
        root: &Path,
        dataset: Option<u32>,
        max_build_bytes: usize,
    ) -> Result<Self, String> {
        Self::load_selected_with_policy(root, dataset, max_build_bytes, &Default::default())
    }
    pub(crate) fn load_selected_with_policy(
        root: &Path,
        dataset: Option<u32>,
        max_build_bytes: usize,
        policy: &crate::policy::RuntimePolicy,
    ) -> Result<Self, String> {
        let source_read_unix_ms = snapshot::now_ms();
        let mut budget = max_build_bytes / 3;
        if dataset.is_some_and(|id| crate::contracts::dataset(id).is_none()) {
            return Err("unregistered source dataset".into());
        }
        let mut rows = std::collections::BTreeMap::new();
        for descriptor in crate::contracts::DATASETS
            .iter()
            .filter(|d| dataset.is_none_or(|id| id == d.id))
            .filter(|d| policy.dataset_enabled(d.id))
        {
            let deadline = Some(
                std::time::Instant::now()
                    + std::time::Duration::from_secs(policy.source_timeout_seconds(descriptor.id)),
            );
            let path = root.join(format!("{}.json", descriptor.name));
            let dataset_budget = policy
                .build_memory_bytes(descriptor.id)
                .map(|bytes| bytes / 3)
                .unwrap_or(budget)
                .min(budget);
            let source = match descriptor.kind {
                "guid_set" => SourceRows::GuidSet(crate::source::read_rows_with_deadline(
                    &path,
                    dataset_budget,
                    deadline,
                )?),
                "string_set" => SourceRows::StringSet(crate::source::read_rows_with_deadline(
                    &path,
                    dataset_budget,
                    deadline,
                )?),
                "int64_set" => SourceRows::Int64Set(crate::source::read_rows_with_deadline(
                    &path,
                    dataset_budget,
                    deadline,
                )?),
                "spatial_set" => SourceRows::SpatialSet(crate::source::read_rows_with_deadline(
                    &path,
                    dataset_budget,
                    deadline,
                )?),
                "fixed_map" => SourceRows::FixedMap(crate::source_map::read_rows_with_deadline(
                    &path,
                    descriptor.id,
                    dataset_budget,
                    deadline,
                )?),
                _ => return Err("source value binding is not implemented for this contract".into()),
            };
            budget = budget.saturating_sub(source.capacity_bytes());
            rows.insert(descriptor.id, source);
        }
        Ok(Self {
            source_read_unix_ms,
            rows,
        })
    }
}
pub fn validate_coordinates(latitude: f64, longitude: f64) -> Result<(), String> {
    if !latitude.is_finite()
        || !longitude.is_finite()
        || !(-90. ..=90.).contains(&latitude)
        || !(-180. ..=180.).contains(&longitude)
    {
        return Err("latitude must be in [-90,90] and longitude in [-180,180]".into());
    }
    Ok(())
}
pub fn canonical(mut key: SpatialKey) -> SpatialKey {
    if key.latitude == 0. {
        key.latitude = 0.;
    }
    if key.longitude == 0. {
        key.longitude = 0.;
    }
    if key.longitude == 180. {
        key.longitude = -180.;
    }
    if key.latitude.abs() == 90. {
        key.longitude = 0.;
    }
    key
}
impl Store {
    // Transient diagnostic-only state. It is deliberately invalid for persistence
    // or publication and must never be advertised as a cluster identity.
    pub(crate) fn uninitialized() -> Self {
        Self {
            snapshots: vec![],
            slots: [None; 32],
            manifest: Manifest {
                version: 3,
                cluster_id: String::new(),
                committed_unix_ms: 0,
                snapshots: vec![],
            },
            generation: 0,
            loaded_unix_ms: 0,
            _temporary: None,
        }
    }
    pub fn load(root: &Path, generation: u64) -> Result<Self, String> {
        let temp = Arc::new(tempfile::tempdir().map_err(|e| e.to_string())?);
        let mut store = Self::build(
            SourceData::load(root)?,
            temp.path(),
            generation,
            1,
            "ephemeral".into(),
        )?;
        store._temporary = Some(temp);
        Ok(store)
    }
    pub fn build(
        data: SourceData,
        root: &Path,
        generation: u64,
        epoch: u64,
        cluster_id: String,
    ) -> Result<Self, String> {
        Self::build_selected(
            data,
            root,
            generation,
            epoch,
            cluster_id,
            None,
            BuildSelection::default(),
        )
    }
    pub fn build_selected(
        mut data: SourceData,
        root: &Path,
        generation: u64,
        epoch: u64,
        cluster_id: String,
        old: Option<&Store>,
        selection: BuildSelection,
    ) -> Result<Self, String> {
        let dataset = selection.dataset;
        if dataset.is_some_and(|id| crate::contracts::dataset(id).is_none())
            || selection
                .duplicates
                .keys()
                .any(|id| crate::contracts::dataset(*id).is_none())
            || selection.duplicates.iter().any(|(id, policy)| {
                *policy == DuplicatePolicy::Deduplicate
                    && crate::contracts::dataset(*id).is_some_and(|d| d.kind == "fixed_map")
            })
        {
            return Err(
                "invalid dataset/duplicate policy; fixed map duplicates must be rejected".into(),
            );
        }
        let mut snapshots = Vec::with_capacity(crate::contracts::DATASET_COUNT);
        for descriptor in crate::contracts::DATASETS {
            if dataset.is_some_and(|id| id != descriptor.id) {
                if let Some(snapshot) = old.and_then(|s| s.snapshot(descriptor.id)) {
                    snapshots.push(snapshot.clone());
                } else if !selection.allow_partial {
                    return Err("missing prior dataset generation".into());
                }
                continue;
            }
            let Some(rows) = data.rows.remove(&descriptor.id) else {
                if selection.allow_partial {
                    continue;
                }
                return Err("missing selected source dataset".into());
            };
            let mut snapshot = crate::source_build::build(
                root,
                descriptor.id,
                generation,
                epoch,
                rows,
                selection
                    .duplicates
                    .get(&descriptor.id)
                    .copied()
                    .unwrap_or_default(),
            )?;
            Arc::get_mut(&mut snapshot)
                .ok_or("unexpected shared build handle")?
                .meta
                .source_read_unix_ms = data.source_read_unix_ms;
            snapshots.push(snapshot);
        }
        Self::from_snapshots(snapshots, cluster_id, !selection.allow_partial)
    }
    fn from_snapshots(
        mut snapshots: Vec<Arc<Snapshot>>,
        cluster_id: String,
        require_complete: bool,
    ) -> Result<Self, String> {
        snapshots.sort_by_key(|s| crate::contracts::dataset_index(s.meta.dataset_id));
        let candidate = Manifest {
            version: 3,
            cluster_id: cluster_id.clone(),
            committed_unix_ms: snapshot::now_ms(),
            snapshots: snapshots.iter().map(|s| s.meta.clone()).collect(),
        };
        if require_complete {
            candidate.validate()?;
        } else {
            candidate.validate_available()?;
        }
        let mut slots = [None; 32];
        for (index, snapshot) in snapshots.iter().enumerate() {
            slots[crate::contracts::dataset_index(snapshot.meta.dataset_id)
                .ok_or("unknown dataset")?] = Some(index);
        }
        let generation = snapshots
            .iter()
            .map(|s| s.meta.generation)
            .max()
            .unwrap_or(0);
        let loaded = snapshots
            .iter()
            .map(|s| s.meta.created_unix_ms)
            .max()
            .unwrap_or(0);
        let manifest = Manifest {
            version: 3,
            cluster_id,
            committed_unix_ms: snapshot::now_ms(),
            snapshots: snapshots.iter().map(|s| s.meta.clone()).collect(),
        };
        Ok(Self {
            snapshots,
            slots,
            manifest,
            generation,
            loaded_unix_ms: loaded as u128,
            _temporary: None,
        })
    }
    pub fn recover(root: &Path) -> Result<Self, String> {
        Self::recover_core(root, true, |_| true)
    }
    pub fn recover_available(root: &Path) -> Result<Self, String> {
        Self::recover_core(root, false, |_| true)
    }
    pub(crate) fn recover_available_for(
        root: &Path,
        included: impl Fn(u32) -> bool,
    ) -> Result<Self, String> {
        Self::recover_core(root, false, included)
    }
    fn recover_core(
        root: &Path,
        require_complete: bool,
        included: impl Fn(u32) -> bool,
    ) -> Result<Self, String> {
        let mut manifests = Vec::new();
        for name in ["active.json", "previous.json", "fallback.json"]
            .map(str::to_owned)
            .into_iter()
            .chain(snapshot::schema_fallback_names())
        {
            if let Ok(manifest) = read::<Manifest>(&root.join(name))
                && manifest.validate_available().is_ok()
            {
                manifests.push(manifest);
            }
        }
        let head = manifests.first().ok_or("no saved authorized manifest")?;
        let mut snapshots = Vec::new();
        for id in crate::contracts::DATASETS.iter().map(|d| d.id) {
            if !included(id) {
                continue;
            }
            let mut candidates: Vec<_> = manifests
                .iter()
                .filter(|m| m.cluster_id == head.cluster_id)
                .flat_map(|m| m.snapshots.iter().filter(|s| s.dataset_id == id))
                .cloned()
                .collect();
            candidates.sort_by_key(|m| std::cmp::Reverse(m.generation));
            let valid = candidates
                .into_iter()
                .find_map(|meta| Snapshot::open(root, meta).ok());
            if let Some(valid) = valid {
                snapshots.push(valid);
            } else if require_complete {
                return Err(format!("no usable authorized snapshot for dataset {id}"));
            }
        }
        Self::from_snapshots(snapshots, head.cluster_id.clone(), require_complete)
    }
    pub fn open_manifest(root: &Path, manifest: Manifest) -> Result<Self, String> {
        manifest.validate()?;
        let mut snapshots = Vec::new();
        for id in crate::contracts::DATASETS.iter().map(|d| d.id) {
            let meta = manifest
                .snapshots
                .iter()
                .find(|s| s.dataset_id == id)
                .ok_or("missing dataset")?;
            snapshots.push(Snapshot::open(root, meta.clone())?);
        }
        let mut store = Self::from_snapshots(snapshots, manifest.cluster_id.clone(), true)?;
        store.manifest = manifest;
        Ok(store)
    }
    pub fn open_available_manifest(root: &Path, manifest: Manifest) -> Result<Self, String> {
        manifest.validate_available()?;
        let snapshots = manifest
            .snapshots
            .iter()
            .filter_map(|meta| Snapshot::open(root, meta.clone()).ok())
            .collect();
        let mut store = Self::from_snapshots(snapshots, manifest.cluster_id.clone(), false)?;
        store.manifest.committed_unix_ms = manifest.committed_unix_ms;
        Ok(store)
    }
    pub fn is_complete(&self) -> bool {
        crate::contracts::DATASETS
            .iter()
            .all(|d| self.snapshot(d.id).is_some())
    }
    pub(crate) fn open_available_with_previous(
        root: &Path,
        manifest: &Manifest,
        previous: Option<&Self>,
        included: impl Fn(u32) -> bool,
    ) -> Result<Self, String> {
        manifest.validate_authority()?;
        if previous.is_some_and(|old| old.manifest.cluster_id != manifest.cluster_id) {
            return Err("cannot merge stores from different clusters".into());
        }
        let mut snapshots = Vec::new();
        for descriptor in crate::contracts::DATASETS.iter().filter(|d| included(d.id)) {
            let old = previous.and_then(|s| s.snapshot(descriptor.id));
            let target = manifest
                .snapshots
                .iter()
                .find(|m| m.dataset_id == descriptor.id);
            let mapped = match (target, old) {
                (Some(meta), Some(old)) if old.meta == *meta => Some(old.clone()),
                (Some(meta), Some(old)) if old.meta.generation >= meta.generation => {
                    if old.meta.generation == meta.generation {
                        return Err("immutable generation metadata changed".into());
                    }
                    Some(old.clone())
                }
                (Some(meta), old) => Snapshot::open(root, meta.clone())
                    .ok()
                    .or_else(|| old.cloned()),
                (None, old) => old.cloned(),
            };
            if let Some(mapped) = mapped {
                snapshots.push(mapped);
            }
        }
        Self::from_snapshots(snapshots, manifest.cluster_id.clone(), false)
    }
    pub fn persist(&self, root: &Path) -> Result<(), String> {
        let previous = Self::recover_available(root).ok().map(|s| s.manifest);
        self.persist_with_previous(root, previous.as_ref())
    }
    pub fn persist_with_previous(
        &self,
        root: &Path,
        previous: Option<&Manifest>,
    ) -> Result<(), String> {
        self.manifest.validate_available()?;
        if let Some(previous) = previous {
            previous.validate_available()?;
            if previous.cluster_id != self.manifest.cluster_id {
                return Err("previous manifest belongs to another cluster".into());
            }
        }
        std::fs::create_dir_all(root).map_err(|e| e.to_string())?;
        for name in snapshot::schema_fallback_names() {
            let version = name
                .trim_start_matches("fallback-schema-")
                .trim_end_matches(".json")
                .parse::<u32>()
                .unwrap();
            let mut cohort = read::<Manifest>(&root.join(&name))
                .ok()
                .filter(|m| {
                    m.cluster_id == self.manifest.cluster_id && m.validate_available().is_ok()
                })
                .unwrap_or(Manifest {
                    version: 3,
                    cluster_id: self.manifest.cluster_id.clone(),
                    committed_unix_ms: self.manifest.committed_unix_ms,
                    snapshots: vec![],
                });
            for meta in previous
                .into_iter()
                .flat_map(|m| &m.snapshots)
                .chain(&self.manifest.snapshots)
                .filter(|m| m.schema_version == version)
            {
                if let Some(slot) = cohort
                    .snapshots
                    .iter_mut()
                    .find(|s| s.dataset_id == meta.dataset_id)
                {
                    if slot.generation < meta.generation {
                        *slot = meta.clone();
                    }
                } else {
                    cohort.snapshots.push(meta.clone());
                }
            }
            if !cohort.snapshots.is_empty() {
                snapshot::atomic_json(&root.join(name), &cohort)?;
            }
        }
        let mut fallback = read::<Manifest>(&root.join("fallback.json"))
            .ok()
            .filter(|m| m.cluster_id == self.manifest.cluster_id && m.validate_available().is_ok())
            .unwrap_or_else(|| self.manifest.clone());
        if let Some(previous) = previous {
            snapshot::atomic_json(&root.join("previous.json"), previous)?;
            for meta in &previous.snapshots {
                let current = self
                    .manifest
                    .snapshots
                    .iter()
                    .find(|s| s.dataset_id == meta.dataset_id);
                if current.is_none_or(|current| meta.generation < current.generation) {
                    if let Some(slot) = fallback
                        .snapshots
                        .iter_mut()
                        .find(|s| s.dataset_id == meta.dataset_id)
                    {
                        *slot = meta.clone();
                    } else {
                        fallback.snapshots.push(meta.clone());
                    }
                }
            }
        }
        snapshot::atomic_json(&root.join("fallback.json"), &fallback)?;
        snapshot::atomic_json(&root.join("active.json"), &self.manifest)
    }
    pub fn replace_only(&mut self, old: &Self, dataset: Option<u32>) -> Result<(), String> {
        if let Some(id) = dataset {
            if crate::contracts::dataset(id).is_none() {
                return Err("unknown dataset".into());
            }
            if self.manifest.cluster_id != old.manifest.cluster_id {
                return Err("cannot merge stores from different clusters".into());
            }
            let require_complete = self.is_complete() && old.is_complete();
            let snapshots = crate::contracts::DATASETS
                .iter()
                .filter_map(|d| {
                    if d.id == id {
                        self.snapshot(d.id)
                    } else {
                        old.snapshot(d.id)
                    }
                    .cloned()
                })
                .collect();
            let mut replacement = Self::from_snapshots(
                snapshots,
                self.manifest.cluster_id.clone(),
                require_complete,
            )?;
            replacement._temporary = self._temporary.clone();
            *self = replacement;
        }
        Ok(())
    }
    /// Reconcile a downloaded/stale candidate without regressing any live dataset.
    pub(crate) fn merge_newer(&mut self, current: &Self) -> Result<(), String> {
        if current.manifest.cluster_id.is_empty() {
            return Ok(());
        }
        if self.manifest.cluster_id != current.manifest.cluster_id {
            return Err("cannot merge stores from different clusters".into());
        }
        let mut snapshots = Vec::new();
        for d in crate::contracts::DATASETS {
            let chosen = match (self.snapshot(d.id), current.snapshot(d.id)) {
                (Some(a), Some(b)) if a.meta.generation == b.meta.generation => {
                    if a.meta != b.meta {
                        return Err("immutable snapshot metadata changed".into());
                    }
                    Some(b)
                }
                (Some(a), Some(b)) => Some(if a.meta.generation > b.meta.generation {
                    a
                } else {
                    b
                }),
                (a, b) => a.or(b),
            };
            if let Some(snapshot) = chosen {
                snapshots.push(snapshot.clone());
            }
        }
        let mut merged = Self::from_snapshots(snapshots, self.manifest.cluster_id.clone(), false)?;
        merged._temporary = self._temporary.clone();
        *self = merged;
        Ok(())
    }
    pub fn counts(&self) -> Vec<usize> {
        crate::contracts::DATASETS
            .iter()
            .map(|d| self.snapshot(d.id).map(|s| s.len()).unwrap_or(0))
            .collect()
    }
    pub fn snapshot(&self, id: u32) -> Option<&Arc<Snapshot>> {
        let index = self.slots[crate::contracts::dataset_index(id)?]?;
        self.snapshots
            .get(index)
            .filter(|s| s.meta.dataset_id == id)
    }
    pub fn lookup(&self, operation: &LookupOperation) -> LookupResult {
        let id = operation.dataset_id();
        let Some(snapshot) = self.snapshot(id) else {
            return LookupResult {
                dataset_id: id,
                generation: 0,
                status: LookupStatus::DatasetUnavailable,
                value: None,
                error: Some("dataset has no validated snapshot".into()),
                stale: false,
                freshness_unknown: true,
                source_read_unix_ms: None,
                snapshot_created_unix_ms: None,
            };
        };
        let execute = || -> Result<(bool, Option<crate::contracts::FixedValue>), String> {
            match &operation.key() {
                crate::contracts::OperationKey::String { value } => Ok((
                    snapshot
                        .find_string(crate::string_key::normalized(value)?.as_bytes())
                        .is_some(),
                    None,
                )),
                crate::contracts::OperationKey::Guid { value } => {
                    Ok((snapshot.find_guid(value).is_some(), None))
                }
                crate::contracts::OperationKey::Int64 { value, fetch } => {
                    let index = snapshot.find(*value);
                    let value = if *fetch {
                        index.map(|i| snapshot.fixed_value(i)).transpose()?
                    } else {
                        None
                    };
                    Ok((index.is_some(), value))
                }
                crate::contracts::OperationKey::Geo {
                    latitude,
                    longitude,
                    accurate,
                } => {
                    validate_coordinates(*latitude, *longitude)?;
                    let key = canonical(SpatialKey {
                        latitude: *latitude,
                        longitude: *longitude,
                        accurate: *accurate,
                    });
                    Ok((snapshot.contains_geo(&key), None))
                }
                crate::contracts::OperationKey::Radius {
                    latitude,
                    longitude,
                    distance_metres,
                } => {
                    validate_coordinates(*latitude, *longitude)?;
                    if !distance_metres.is_finite() || *distance_metres < 0. {
                        return Err("distance_metres must be finite and nonnegative".into());
                    }
                    let key = canonical(SpatialKey {
                        latitude: *latitude,
                        longitude: *longitude,
                        accurate: false,
                    });
                    let angle = (*distance_metres / EARTH_RADIUS_METRES).min(std::f64::consts::PI);
                    if *distance_metres == 0. {
                        let mut other = key.clone();
                        other.accurate = true;
                        return Ok((
                            snapshot.contains_geo(&key) || snapshot.contains_geo(&other),
                            None,
                        ));
                    }
                    if *distance_metres >= EARTH_RADIUS_METRES * std::f64::consts::PI {
                        return Ok((!snapshot.is_empty(), None));
                    }
                    let chord = 2. * (angle / 2.).sin();
                    Ok((
                        snapshot.close_to(
                            snapshot::unit_point(key.latitude, key.longitude),
                            chord * chord,
                        ),
                        None,
                    ))
                }
            }
        };
        let (status, value, error) = match execute() {
            Ok((found, value)) => (
                if found {
                    LookupStatus::Found
                } else {
                    LookupStatus::NotFound
                },
                value,
                None,
            ),
            Err(error) => (LookupStatus::InvalidKey, None, Some(error)),
        };
        LookupResult {
            dataset_id: id,
            generation: snapshot.meta.generation,
            status,
            value,
            error,
            stale: false,
            freshness_unknown: true,
            source_read_unix_ms: (snapshot.meta.source_read_unix_ms > 0)
                .then_some(snapshot.meta.source_read_unix_ms),
            snapshot_created_unix_ms: Some(snapshot.meta.created_unix_ms),
        }
    }
}
