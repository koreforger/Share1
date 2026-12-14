//! Immutable V3 files. This module owns the only unsafe mmap creation.
use crate::store::SpatialKey as GeoLocationKey;
use memmap2::Mmap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

pub const HEADER: usize = 128;
pub const SPATIAL_KIND: u8 = 4;
pub(crate) fn schema_fallback_names() -> Vec<String> {
    crate::contracts::DATASETS
        .iter()
        .flat_map(|d| d.decoders.iter().map(|decoder| decoder.schema_version))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(|version| format!("fallback-schema-{version}.json"))
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotMeta {
    pub dataset_id: u32,
    pub schema_version: u32,
    pub generation: u64,
    pub epoch: u64,
    pub created_unix_ms: u64,
    #[serde(default)]
    pub source_read_unix_ms: u64,
    pub record_count: u64,
    pub byte_length: u64,
    pub sha256: String,
    pub file: String,
    pub kind: u8,
    pub key_stride: u32,
    pub value_stride: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layout_fingerprint: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Manifest {
    pub version: u32,
    pub cluster_id: String,
    pub committed_unix_ms: u64,
    pub snapshots: Vec<SnapshotMeta>,
}
impl Manifest {
    pub fn validate(&self) -> Result<(), String> {
        if self.snapshots.len() != crate::contracts::DATASET_COUNT {
            return Err("incomplete active manifest".into());
        }
        self.validate_authority()
    }
    // A registered append-only contract may inherit a committed head containing
    // fewer datasets. This permits election/rebuild, never activation or lookup.
    pub(crate) fn validate_authority(&self) -> Result<(), String> {
        if self.snapshots.is_empty() {
            return Err("empty authority manifest".into());
        }
        self.validate_available()
    }
    // Node-local availability may contain fewer mappings, including none. This
    // never relaxes complete publication validation or per-file validation.
    pub(crate) fn validate_available(&self) -> Result<(), String> {
        if self.version != 3
            || self.cluster_id.is_empty()
            || self.cluster_id.len() > 200
            || self.cluster_id.chars().any(char::is_control)
            || self.snapshots.len() > crate::contracts::DATASET_COUNT
        {
            return Err("invalid manifest identity".into());
        }
        let mut ids = std::collections::HashSet::new();
        for m in &self.snapshots {
            let descriptor = crate::contracts::dataset(m.dataset_id).ok_or("unknown dataset")?;
            let (kind, key, value) = (
                descriptor.snapshot_kind,
                descriptor.key_stride as u64,
                descriptor.value_stride as u64,
            );
            if !ids.insert(m.dataset_id)
                || !m.matches_layout(descriptor)
                || crate::contracts::decoder(m.dataset_id, m.schema_version).is_none()
                || m.generation == 0
                || m.generation > i64::MAX as u64
                || m.epoch == 0
                || m.epoch > i64::MAX as u64
                || m.kind != kind
                || m.key_stride as u64 != key
                || m.value_stride as u64 != value
                || !valid_length(
                    m.record_count,
                    key,
                    value,
                    m.byte_length,
                    descriptor.kind == "string_set",
                )
                || hex::decode(&m.sha256)
                    .map(|h| h.len() != 32)
                    .unwrap_or(true)
            {
                return Err("invalid manifest dataset metadata".into());
            }
            safe_path(std::path::Path::new(""), &m.file)?;
        }
        Ok(())
    }
}
fn valid_length(count: u64, key: u64, value: u64, length: u64, string: bool) -> bool {
    let minimum = count
        .checked_mul(key + value)
        .and_then(|n| n.checked_add(128));
    if string {
        minimum.is_some_and(|min| {
            length >= min
                && count
                    .checked_mul(512)
                    .and_then(|n| min.checked_add(n))
                    .is_some_and(|max| length <= max)
                && (count > 0 || length == 128)
        })
    } else {
        minimum == Some(length)
    }
}
impl SnapshotMeta {
    fn matches_layout(&self, descriptor: &crate::contracts::DatasetDescriptor) -> bool {
        let Some(decoder) = descriptor
            .decoders
            .iter()
            .find(|d| d.schema_version == self.schema_version)
        else {
            return false;
        };
        self.layout_fingerprint
            .as_ref()
            .map(|hash| hash.eq_ignore_ascii_case(decoder.layout_fingerprint))
            .unwrap_or(decoder.allow_legacy_without_fingerprint)
    }
}
pub struct Snapshot {
    pub meta: SnapshotMeta,
    bytes: Mmap,
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
pub fn atomic_json<T: Serialize>(path: &Path, value: &T) -> Result<(), String> {
    let mut tmp = tempfile::NamedTempFile::new_in(path.parent().ok_or("missing parent")?)
        .map_err(|e| e.to_string())?;
    serde_json::to_writer(&mut tmp, value).map_err(|e| e.to_string())?;
    tmp.flush()
        .and_then(|_| tmp.as_file().sync_all())
        .map_err(|e| e.to_string())?;
    tmp.persist(path).map_err(|e| e.to_string())?;
    Ok(())
}
pub fn safe_path(root: &Path, name: &str) -> Result<PathBuf, String> {
    if name.is_empty() || name.contains(['/', '\\', ':']) || name == "." || name == ".." {
        return Err("invalid snapshot name".into());
    }
    Ok(root.join(name))
}
fn hash_file(file: &mut File) -> Result<String, String> {
    file.seek(SeekFrom::Start(0)).map_err(|e| e.to_string())?;
    let mut hash = Sha256::new();
    let mut header = [0_u8; HEADER];
    file.read_exact(&mut header).map_err(|e| e.to_string())?;
    header[88..120].fill(0);
    hash.update(header);
    let mut buffer = vec![0_u8; 1024 * 1024];
    loop {
        let n = file.read(&mut buffer).map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    Ok(hex::encode(hash.finalize()))
}
fn put32(b: &mut [u8], at: usize, v: u32) {
    b[at..at + 4].copy_from_slice(&v.to_le_bytes());
}
fn put64(b: &mut [u8], at: usize, v: u64) {
    b[at..at + 8].copy_from_slice(&v.to_le_bytes());
}
fn u32at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}
fn u64at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}
fn f64at(b: &[u8], at: usize) -> f64 {
    f64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

pub struct SnapshotWriter {
    file: File,
    path: PathBuf,
    meta: SnapshotMeta,
    key_length: u64,
    value_offset: u64,
}
impl SnapshotWriter {
    pub fn new(
        root: &Path,
        dataset: u32,
        generation: u64,
        epoch: u64,
        count: usize,
    ) -> Result<Self, String> {
        Self::new_string(root, dataset, generation, epoch, count, 0)
    }
    pub fn new_string(
        root: &Path,
        dataset: u32,
        generation: u64,
        epoch: u64,
        count: usize,
        pool: u64,
    ) -> Result<Self, String> {
        fs::create_dir_all(root).map_err(|e| e.to_string())?;
        let descriptor = crate::contracts::dataset(dataset).ok_or("unknown dataset")?;
        let (kind, key_stride, value_stride, key_encoding, value_encoding) = (
            descriptor.snapshot_kind,
            descriptor.key_stride,
            descriptor.value_stride,
            descriptor.key_encoding,
            descriptor.value_encoding,
        );
        if generation == 0 || generation > i64::MAX as u64 || epoch == 0 || epoch > i64::MAX as u64
        {
            return Err("invalid generation/epoch".into());
        }
        let key_length = (count as u64)
            .checked_mul(key_stride as u64)
            .ok_or("size overflow")?;
        let value_offset = HEADER as u64 + key_length;
        let length = value_offset
            .checked_add(
                (count as u64)
                    .checked_mul(value_stride as u64)
                    .ok_or("size overflow")?,
            )
            .and_then(|n| n.checked_add(pool))
            .ok_or("size overflow")?;
        if (pool > 0 && descriptor.kind != "string_set")
            || !valid_length(
                count as u64,
                key_stride as u64,
                value_stride as u64,
                length,
                descriptor.kind == "string_set",
            )
        {
            return Err("invalid string pool length".into());
        }
        let name = format!("{dataset}-{generation}-{}.snapshot", uuid::Uuid::new_v4());
        let path = root.join(&name);
        let mut file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|e| e.to_string())?;
        let mut header = [0_u8; HEADER];
        header[..8].copy_from_slice(b"MMCACHE\0");
        header[8..10].copy_from_slice(&3_u16.to_le_bytes());
        header[10..12].copy_from_slice(&128_u16.to_le_bytes());
        put32(&mut header, 12, dataset);
        put32(&mut header, 16, descriptor.schema_version);
        header[20] = kind;
        header[21] = key_encoding;
        header[22] = value_encoding;
        header[23] = 1;
        let created = now_ms();
        put64(&mut header, 24, generation);
        put64(&mut header, 32, epoch);
        put64(&mut header, 40, created);
        put64(&mut header, 48, count as u64);
        put64(&mut header, 56, HEADER as u64);
        put64(&mut header, 64, key_length);
        put64(&mut header, 72, value_offset);
        put64(&mut header, 80, length - value_offset);
        put32(&mut header, 120, key_stride);
        put32(&mut header, 124, value_stride);
        file.write_all(&header).map_err(|e| e.to_string())?;
        Ok(Self {
            file,
            path,
            key_length,
            value_offset,
            meta: SnapshotMeta {
                dataset_id: dataset,
                schema_version: descriptor.schema_version,
                generation,
                epoch,
                created_unix_ms: created,
                source_read_unix_ms: 0,
                record_count: count as u64,
                byte_length: length,
                sha256: String::new(),
                file: name,
                kind,
                key_stride,
                value_stride,
                layout_fingerprint: Some(descriptor.layout_fingerprint.into()),
            },
        })
    }
    pub fn write(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.file.write_all(bytes).map_err(|e| e.to_string())
    }
    pub fn finish(mut self) -> Result<Arc<Snapshot>, String> {
        if self.file.stream_position().map_err(|e| e.to_string())? != self.meta.byte_length {
            return Err("snapshot length mismatch".into());
        }
        self.file.flush().map_err(|e| e.to_string())?;
        self.meta.sha256 = hash_file(&mut self.file)?;
        self.file
            .seek(SeekFrom::Start(88))
            .map_err(|e| e.to_string())?;
        self.file
            .write_all(&hex::decode(&self.meta.sha256).unwrap())
            .and_then(|_| self.file.sync_all())
            .map_err(|e| e.to_string())?;
        let root = self.path.parent().unwrap();
        let _ = (self.key_length, self.value_offset);
        Snapshot::open(root, self.meta)
    }
}
impl Snapshot {
    pub fn open(root: &Path, meta: SnapshotMeta) -> Result<Arc<Self>, String> {
        let descriptor = crate::contracts::dataset(meta.dataset_id).ok_or("unknown dataset")?;
        if !meta.matches_layout(descriptor) {
            return Err("snapshot layout fingerprint does not match a supported decoder".into());
        }
        let mut file = File::open(safe_path(root, &meta.file)?).map_err(|e| e.to_string())?;
        if file.metadata().map_err(|e| e.to_string())?.len() != meta.byte_length
            || meta.byte_length < HEADER as u64
        {
            return Err("snapshot length mismatch".into());
        }
        if hash_file(&mut file)? != meta.sha256 {
            return Err("snapshot hash mismatch".into());
        }
        // SAFETY: generation files are immutable and service-owned. No code opens them for
        // modification after publication. ACLs must deny writes to consumers.
        let bytes = unsafe { memmap2::MmapOptions::new().map(&file) }.map_err(|e| e.to_string())?;
        let b = &bytes;
        let expected = (
            descriptor.snapshot_kind,
            descriptor.key_encoding,
            descriptor.value_encoding,
            descriptor.key_stride as u64,
            descriptor.value_stride as u64,
        );
        let key_len = meta
            .record_count
            .checked_mul(expected.3)
            .ok_or("size overflow")?;
        let value_len = if descriptor.kind == "string_set" {
            meta.byte_length
                .checked_sub(128 + key_len)
                .ok_or("invalid string pool")?
        } else {
            meta.record_count
                .checked_mul(expected.4)
                .ok_or("size overflow")?
        };
        if &b[..8] != b"MMCACHE\0"
            || b[8..12] != [3, 0, 128, 0]
            || u32at(b, 12) != meta.dataset_id
            || u32at(b, 16) != meta.schema_version
            || crate::contracts::decoder(meta.dataset_id, meta.schema_version).is_none()
            || (
                b[20],
                b[21],
                b[22],
                u32at(b, 120) as u64,
                u32at(b, 124) as u64,
            ) != expected
            || b[23] != 1
            || u64at(b, 24) != meta.generation
            || meta.generation == 0
            || meta.generation > i64::MAX as u64
            || u64at(b, 32) != meta.epoch
            || meta.epoch == 0
            || u64at(b, 40) != meta.created_unix_ms
            || u64at(b, 48) != meta.record_count
            || u64at(b, 56) != 128
            || u64at(b, 64) != key_len
            || u64at(b, 72) != 128 + key_len
            || u64at(b, 80) != value_len
            || 128_u64
                .checked_add(key_len)
                .and_then(|v| v.checked_add(value_len))
                != Some(meta.byte_length)
            || hex::encode(&b[88..120]) != meta.sha256
        {
            return Err("invalid snapshot header".into());
        }
        let snapshot = Self { meta, bytes };
        if descriptor.kind == "string_set" {
            let mut offset = HEADER + snapshot.len() * 16;
            let mut previous: &[u8] = &[];
            for i in 0..snapshot.len() {
                let at = HEADER + i * 16;
                let length = u32at(&snapshot.bytes, at + 8) as usize;
                if u64at(&snapshot.bytes, at) != offset as u64
                    || u32at(&snapshot.bytes, at + 12) != 0
                    || length == 0
                    || length > 512
                    || offset
                        .checked_add(length)
                        .is_none_or(|end| end > snapshot.bytes.len())
                {
                    return Err("invalid string index bounds".into());
                }
                let key = &snapshot.bytes[offset..offset + length];
                let text = std::str::from_utf8(key).map_err(|_| "invalid string UTF-8")?;
                if crate::string_key::normalized(text)? != text || (i > 0 && previous >= key) {
                    return Err("noncanonical/unordered/duplicate string key".into());
                }
                previous = key;
                offset += length;
            }
            if offset != snapshot.bytes.len() {
                return Err("unreferenced string pool bytes".into());
            }
        } else if descriptor.snapshot_kind == SPATIAL_KIND {
            let mut previous = None;
            for i in 0..snapshot.len() {
                let key = snapshot.geo(i);
                crate::store::validate_coordinates(key.latitude, key.longitude)?;
                if snapshot.bytes[128 + i * 24 + 16] > 1
                    || snapshot.bytes[128 + i * 24 + 17..128 + (i + 1) * 24]
                        .iter()
                        .any(|b| *b != 0)
                {
                    return Err("invalid spatial key padding".into());
                }
                if let Some(p) = &previous
                    && compare_geo(p, &key).is_ge()
                {
                    return Err("unordered/duplicate geo keys".into());
                }
                previous = Some(key);
            }
            snapshot.validate_kd(0, snapshot.len(), 0, [-1.000000001; 3], [1.000000001; 3])?;
        } else if descriptor.key_encoding == 2 {
            let keys = &snapshot.bytes[HEADER..HEADER + snapshot.len() * 16];
            for pair in keys.as_chunks::<16>().0.windows(2).map(|p| (&p[0], &p[1])) {
                if pair.0 >= pair.1 {
                    return Err("unordered/duplicate GUID keys".into());
                }
            }
        } else {
            let mut previous = None;
            for i in 0..snapshot.len() {
                let key = snapshot.int64_key(i);
                if previous.is_some_and(|p| p >= key) {
                    return Err("unordered/duplicate keys".into());
                }
                previous = Some(key);
                if snapshot.meta.value_stride > 0 {
                    snapshot.fixed_value(i)?;
                }
            }
        }
        Ok(Arc::new(snapshot))
    }
    pub fn len(&self) -> usize {
        self.meta.record_count as usize
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn int64_key(&self, index: usize) -> i64 {
        i64::from_le_bytes(
            self.bytes[128 + index * 8..136 + index * 8]
                .try_into()
                .unwrap(),
        )
    }
    pub fn find(&self, key: i64) -> Option<usize> {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let mid = low + (high - low) / 2;
            match self.int64_key(mid).cmp(&key) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                _ => return Some(mid),
            }
        }
        None
    }
    pub fn find_guid(&self, key: &uuid::Uuid) -> Option<usize> {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let mid = low + (high - low) / 2;
            let bytes = &self.bytes[HEADER + mid * 16..HEADER + (mid + 1) * 16];
            match bytes.cmp(key.as_bytes()) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                _ => return Some(mid),
            }
        }
        None
    }
    pub fn find_string(&self, key: &[u8]) -> Option<usize> {
        let mut low = 0;
        let mut high = self.len();
        while low < high {
            let mid = low + (high - low) / 2;
            let at = HEADER + mid * 16;
            let offset = u64at(&self.bytes, at) as usize;
            let length = u32at(&self.bytes, at + 8) as usize;
            match self.bytes[offset..offset + length].cmp(key) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }
    pub fn fixed_value(&self, i: usize) -> Result<crate::contracts::FixedValue, String> {
        if i >= self.len() {
            return Err("value index outside snapshot".into());
        }
        let stride = self.meta.value_stride as usize;
        let at = HEADER
            .checked_add(
                self.len()
                    .checked_mul(self.meta.key_stride as usize)
                    .ok_or("value offset overflow")?,
            )
            .and_then(|n| {
                i.checked_mul(stride)
                    .and_then(|offset| n.checked_add(offset))
            })
            .ok_or("value offset overflow")?;
        let end = at.checked_add(stride).ok_or("value offset overflow")?;
        crate::contracts::decode_fixed_value(
            self.meta.dataset_id,
            self.bytes.get(at..end).ok_or("value outside snapshot")?,
        )
    }
    pub fn geo(&self, i: usize) -> GeoLocationKey {
        let at = 128 + i * 24;
        GeoLocationKey {
            latitude: f64at(&self.bytes, at),
            longitude: f64at(&self.bytes, at + 8),
            accurate: self.bytes[at + 16] != 0,
        }
    }
    pub fn contains_geo(&self, key: &GeoLocationKey) -> bool {
        let (mut low, mut high) = (0, self.len());
        while low < high {
            let mid = low + (high - low) / 2;
            match compare_geo(&self.geo(mid), key) {
                std::cmp::Ordering::Less => low = mid + 1,
                std::cmp::Ordering::Greater => high = mid,
                _ => return true,
            }
        }
        false
    }
    fn point(&self, i: usize) -> [f64; 3] {
        let at = 128 + self.len() * 24 + i * 24;
        [
            f64at(&self.bytes, at),
            f64at(&self.bytes, at + 8),
            f64at(&self.bytes, at + 16),
        ]
    }
    fn validate_kd(
        &self,
        low: usize,
        high: usize,
        depth: usize,
        bounds_low: [f64; 3],
        bounds_high: [f64; 3],
    ) -> Result<(), String> {
        if low >= high {
            return Ok(());
        }
        let mid = low + (high - low) / 2;
        let p = self.point(mid);
        if (0..3).any(|a| !p[a].is_finite() || p[a] < bounds_low[a] || p[a] > bounds_high[a])
            || (p.iter().map(|v| v * v).sum::<f64>() - 1.).abs() > 1e-8
        {
            return Err("invalid spatial index".into());
        }
        let axis = depth % 3;
        let mut left = bounds_high;
        left[axis] = p[axis];
        let mut right = bounds_low;
        right[axis] = p[axis];
        self.validate_kd(low, mid, depth + 1, bounds_low, left)?;
        self.validate_kd(mid + 1, high, depth + 1, right, bounds_high)
    }
    pub fn close_to(&self, point: [f64; 3], radius_squared: f64) -> bool {
        self.search_kd(0, self.len(), 0, point, radius_squared)
    }
    fn search_kd(&self, low: usize, high: usize, depth: usize, q: [f64; 3], radius: f64) -> bool {
        if low >= high {
            return false;
        }
        let mid = low + (high - low) / 2;
        let p = self.point(mid);
        let delta = q[depth % 3] - p[depth % 3];
        if (0..3).map(|a| (q[a] - p[a]).powi(2)).sum::<f64>() <= radius {
            return true;
        }
        let (near, far) = if delta < 0. {
            ((low, mid), (mid + 1, high))
        } else {
            ((mid + 1, high), (low, mid))
        };
        self.search_kd(near.0, near.1, depth + 1, q, radius)
            || delta * delta <= radius && self.search_kd(far.0, far.1, depth + 1, q, radius)
    }
}
pub fn compare_geo(a: &GeoLocationKey, b: &GeoLocationKey) -> std::cmp::Ordering {
    a.latitude
        .total_cmp(&b.latitude)
        .then(a.longitude.total_cmp(&b.longitude))
        .then(a.accurate.cmp(&b.accurate))
}
pub fn unit_point(latitude: f64, longitude: f64) -> [f64; 3] {
    let (lat, lon) = (latitude.to_radians(), longitude.to_radians());
    [lat.cos() * lon.cos(), lat.cos() * lon.sin(), lat.sin()]
}
pub fn arrange_kd(points: &mut [[f64; 3]], depth: usize) {
    if points.is_empty() {
        return;
    }
    let mid = points.len() / 2;
    points.select_nth_unstable_by(mid, |a, b| a[depth % 3].total_cmp(&b[depth % 3]));
    let (left, right) = points.split_at_mut(mid);
    arrange_kd(left, depth + 1);
    arrange_kd(&mut right[1..], depth + 1);
}
