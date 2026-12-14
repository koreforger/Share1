//! Build registered source kinds without dispatching on dataset IDs.
use crate::{
    snapshot::{self, Snapshot, SnapshotWriter},
    store::{DuplicatePolicy, SourceRows, canonical, validate_coordinates},
};
use std::{path::Path, sync::Arc};

pub(crate) fn build(
    root: &Path,
    dataset: u32,
    generation: u64,
    epoch: u64,
    rows: SourceRows,
    duplicates: DuplicatePolicy,
) -> Result<Arc<Snapshot>, String> {
    let descriptor = crate::contracts::dataset(dataset).ok_or("unregistered source dataset")?;
    let mut buffer = Vec::with_capacity(65536);
    match rows {
        SourceRows::StringSet(mut rows) if descriptor.kind == "string_set" => {
            rows.sort_unstable_by(|a, b| a.bytes().cmp(b.bytes()));
            if duplicates == DuplicatePolicy::Reject
                && rows.windows(2).any(|p| p[0].bytes() == p[1].bytes())
            {
                return Err(format!(
                    "dataset {dataset}: duplicate normalized string key"
                ));
            }
            let original = rows.len();
            rows.dedup_by(|a, b| a.bytes() == b.bytes());
            audit(dataset, original, rows.len());
            let pool = rows.iter().try_fold(0_u64, |sum, row| {
                sum.checked_add(row.bytes().len() as u64)
                    .ok_or("string pool overflow")
            })?;
            let mut writer =
                SnapshotWriter::new_string(root, dataset, generation, epoch, rows.len(), pool)?;
            let mut offset = 128_u64 + rows.len() as u64 * 16;
            for chunk in rows.chunks(4096) {
                buffer.clear();
                for key in chunk {
                    buffer.extend_from_slice(&offset.to_le_bytes());
                    buffer.extend_from_slice(&(key.bytes().len() as u32).to_le_bytes());
                    buffer.extend_from_slice(&0_u32.to_le_bytes());
                    offset += key.bytes().len() as u64;
                }
                writer.write(&buffer)?;
            }
            for chunk in rows.chunks(128) {
                buffer.clear();
                for key in chunk {
                    buffer.extend_from_slice(key.bytes());
                }
                writer.write(&buffer)?;
            }
            writer.finish()
        }
        SourceRows::GuidSet(mut rows) if descriptor.kind == "guid_set" => {
            rows.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
            if duplicates == DuplicatePolicy::Reject && rows.windows(2).any(|p| p[0] == p[1]) {
                return Err(format!(
                    "dataset {dataset}: duplicate GUID key; source rejected"
                ));
            }
            let original = rows.len();
            rows.dedup();
            audit(dataset, original, rows.len());
            let mut writer = SnapshotWriter::new(root, dataset, generation, epoch, rows.len())?;
            for chunk in rows.chunks(4096) {
                buffer.clear();
                for key in chunk {
                    buffer.extend_from_slice(key.as_bytes());
                }
                writer.write(&buffer)?;
            }
            writer.finish()
        }
        SourceRows::Int64Set(mut rows) if descriptor.kind == "int64_set" => {
            rows.sort_unstable();
            if duplicates == DuplicatePolicy::Reject && rows.windows(2).any(|p| p[0] == p[1]) {
                return Err(format!("dataset {dataset}: duplicate key; source rejected"));
            }
            let original = rows.len();
            rows.dedup();
            audit(dataset, original, rows.len());
            let mut writer = SnapshotWriter::new(root, dataset, generation, epoch, rows.len())?;
            for chunk in rows.chunks(8192) {
                buffer.clear();
                for key in chunk {
                    buffer.extend_from_slice(&key.to_le_bytes());
                }
                writer.write(&buffer)?;
            }
            writer.finish()
        }
        SourceRows::SpatialSet(mut rows) if descriptor.kind == "spatial_set" => {
            for point in &mut rows {
                validate_coordinates(point.latitude, point.longitude)?;
                *point = canonical(point.clone());
            }
            rows.sort_unstable_by(snapshot::compare_geo);
            if duplicates == DuplicatePolicy::Reject
                && rows
                    .windows(2)
                    .any(|p| snapshot::compare_geo(&p[0], &p[1]).is_eq())
            {
                return Err(format!(
                    "dataset {dataset}: duplicate canonical geo key; source rejected"
                ));
            }
            let original = rows.len();
            rows.dedup_by(|a, b| snapshot::compare_geo(a, b).is_eq());
            audit(dataset, original, rows.len());
            let mut points: Vec<_> = rows
                .iter()
                .map(|p| snapshot::unit_point(p.latitude, p.longitude))
                .collect();
            snapshot::arrange_kd(&mut points, 0);
            let mut writer = SnapshotWriter::new(root, dataset, generation, epoch, rows.len())?;
            for chunk in rows.chunks(2048) {
                buffer.clear();
                for p in chunk {
                    buffer.extend_from_slice(&p.latitude.to_le_bytes());
                    buffer.extend_from_slice(&p.longitude.to_le_bytes());
                    buffer.push(u8::from(p.accurate));
                    buffer.extend_from_slice(&[0; 7]);
                }
                writer.write(&buffer)?;
            }
            for chunk in points.chunks(2048) {
                buffer.clear();
                for point in chunk {
                    for axis in point {
                        buffer.extend_from_slice(&axis.to_le_bytes());
                    }
                }
                writer.write(&buffer)?;
            }
            writer.finish()
        }
        SourceRows::FixedMap(rows)
            if descriptor.kind == "fixed_map" && rows.dataset() == dataset =>
        {
            if duplicates != DuplicatePolicy::Reject {
                return Err("fixed map duplicates must be rejected".into());
            }
            let mut order = Vec::new();
            order
                .try_reserve_exact(rows.len())
                .map_err(|_| "source sort allocation failed")?;
            order.extend(0..rows.len());
            order.sort_unstable_by_key(|index| rows.keys[*index]);
            if order.windows(2).any(|p| rows.keys[p[0]] == rows.keys[p[1]]) {
                return Err(format!(
                    "dataset {dataset}: duplicate map key; source rejected"
                ));
            }
            let mut writer = SnapshotWriter::new(root, dataset, generation, epoch, rows.len())?;
            for chunk in order.chunks(8192) {
                buffer.clear();
                for index in chunk {
                    buffer.extend_from_slice(&rows.keys[*index].to_le_bytes());
                }
                writer.write(&buffer)?;
            }
            let stride = rows.stride();
            for chunk in order.chunks((65536 / stride).max(1)) {
                buffer.clear();
                for index in chunk {
                    let start = index * stride;
                    buffer.extend_from_slice(
                        rows.values
                            .get(start..start + stride)
                            .ok_or("invalid source value buffer")?,
                    );
                }
                writer.write(&buffer)?;
            }
            writer.finish()
        }
        _ => Err("source kind/value binding does not match the registered dataset".into()),
    }
}
fn audit(dataset: u32, original: usize, normalized: usize) {
    if original != normalized {
        tracing::warn!(
            dataset,
            removed = original - normalized,
            policy = "deduplicate",
            "explicit duplicate policy applied"
        );
    }
}
