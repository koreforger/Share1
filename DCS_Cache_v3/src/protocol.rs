use crate::{
    api::{AppState, MAX_BATCH_OPERATIONS, error},
    contracts::LookupOperation,
    store::{LookupResult, LookupStatus},
};
use axum::{
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use std::{collections::HashSet, sync::atomic::Ordering};
fn u32at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}
fn i64at(b: &[u8], at: usize) -> i64 {
    i64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}
struct Entry {
    id: u32,
    dataset: u32,
    schema: u32,
    preferred: i64,
    operation: Option<LookupOperation>,
    status: Option<LookupStatus>,
}
fn parse(body: &[u8]) -> Result<Vec<Entry>, String> {
    if body.len() < 28
        || &body[..4] != b"DCL3"
        || body[4..6] != [3, 0]
        || body[7] != 0
        || body[6] & !2 != 0
    {
        return Err("invalid binary header".into());
    }
    let count = u32at(body, 24) as usize;
    if count == 0 || count > MAX_BATCH_OPERATIONS {
        return Err("invalid operation count".into());
    }
    let mut entries = Vec::with_capacity(count);
    let mut ids = HashSet::new();
    let mut at = 28;
    for _ in 0..count {
        if body.len().saturating_sub(at) < 4 {
            return Err("truncated record length".into());
        }
        let len = u32at(body, at) as usize;
        at += 4;
        if len < 28 || len > body.len().saturating_sub(at) {
            return Err("invalid record length".into());
        }
        let b = &body[at..at + len];
        at += len;
        let id = u32at(b, 0);
        let dataset = u32at(b, 4);
        let schema = u32at(b, 8);
        let opcode = b[12];
        let preferred = i64at(b, 16);
        let key_len = u32at(b, 24) as usize;
        if !ids.insert(id)
            || b[13..16] != [0; 3]
            || preferred < 0
            || (key_len > 512
                && !crate::contracts::dataset(dataset).is_some_and(|d| d.kind == "string_set"))
            || key_len != len - 28
        {
            return Err("malformed operation".into());
        }
        let key = &b[28..];
        let (mut operation, mut status) = (None, None);
        if crate::contracts::dataset(dataset).is_none() {
            status = Some(LookupStatus::DatasetUnavailable);
        } else if crate::contracts::decoder(dataset, schema).is_none() {
            status = Some(LookupStatus::SchemaMismatch);
        } else {
            operation = LookupOperation::decode_binary(dataset, opcode, key);
            if operation.is_none() {
                status = Some(LookupStatus::InvalidKey);
            }
        }
        entries.push(Entry {
            id,
            dataset,
            schema,
            preferred,
            operation,
            status,
        });
    }
    if at != body.len() {
        return Err("unexpected trailing bytes".into());
    }
    Ok(entries)
}

pub async fn handle(state: &AppState, headers: &HeaderMap, body: &[u8]) -> Response {
    let entries = match parse(body) {
        Ok(e) => e,
        Err(_) => return error(StatusCode::BAD_REQUEST, "malformed DCL3 envelope").into_response(),
    };
    if entries.len() > state.runtime.options.policy.max_batch_operations {
        return error(
            StatusCode::BAD_REQUEST,
            "operation count exceeds configured batch bounds",
        )
        .into_response();
    }
    let principal = match state.principal(headers) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    if !state
        .runtime
        .fits_lookup_response(entries.iter().map(|entry| {
            (
                entry.dataset,
                entry
                    .operation
                    .as_ref()
                    .is_some_and(|op| op.returns_value())
                    && principal.has("reader")
                    && principal.dataset(entry.dataset),
            )
        }))
    {
        state
            .runtime
            .telemetry
            .response_budget_rejected
            .fetch_add(1, Ordering::Relaxed);
        return error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "lookup response budget exceeded; use a smaller batch",
        )
        .into_response();
    }
    let store = state.current();
    state.runtime.requests.fetch_add(1, Ordering::Relaxed);
    state
        .runtime
        .lookups
        .fetch_add(entries.len() as u64, Ordering::Relaxed);
    let mut response = body[..28].to_vec();
    response[6] |= 1;
    let metadata = body[6] & 2 != 0;
    let mut results = Vec::with_capacity(entries.len());
    let mut preferred = [0i64; crate::contracts::DATASET_COUNT];
    for entry in &entries {
        if let Some(index) = crate::contracts::dataset_index(entry.dataset) {
            let p = &mut preferred[index];
            *p = (*p).max(entry.preferred);
        }
    }
    let preferences = crate::api::routing_preferences(
        state,
        preferred
            .iter()
            .enumerate()
            .map(|(i, g)| (crate::contracts::DATASETS[i].id, *g as u64))
            .collect(),
    );
    for entry in &entries {
        let mut result = if !principal.has("reader") || !principal.dataset(entry.dataset) {
            LookupResult {
                dataset_id: entry.dataset,
                generation: 0,
                status: LookupStatus::NotAuthorised,
                value: None,
                error: None,
                stale: false,
                freshness_unknown: true,
                source_read_unix_ms: None,
                snapshot_created_unix_ms: None,
            }
        } else if let Some(op) = &entry.operation {
            state.read_result(&principal, op, &store)
        } else {
            LookupResult {
                dataset_id: entry.dataset,
                generation: store
                    .snapshot(entry.dataset)
                    .map(|s| s.meta.generation)
                    .unwrap_or(0),
                status: entry.status.clone().unwrap_or(LookupStatus::Failed),
                value: None,
                error: None,
                stale: false,
                freshness_unknown: true,
                source_read_unix_ms: None,
                snapshot_created_unix_ms: None,
            }
        };
        crate::routing::apply_preference(&mut result, &preferences);
        results.push(result);
    }
    let operations = entries
        .iter()
        .map(|entry| entry.operation.clone())
        .collect::<Vec<_>>();
    crate::api::resolve_groups(state, headers, &operations, &mut results, &preferences).await;
    for (entry, result) in entries.into_iter().zip(results) {
        state.runtime.telemetry.outcome(&result);
        let status = match result.status {
            LookupStatus::Found => 1,
            LookupStatus::NotFound => 2,
            LookupStatus::DatasetUnavailable => 3,
            LookupStatus::InvalidKey => 4,
            LookupStatus::SchemaMismatch => 5,
            LookupStatus::NotAuthorised => 6,
            LookupStatus::Failed => 7,
        };
        if status > 2 {
            state.runtime.lookup_errors.fetch_add(1, Ordering::Relaxed);
        }
        let value = result.value.map(|v| v.encode()).unwrap_or_default();
        response.extend_from_slice(
            &((28 + value.len() + if metadata { 16 } else { 0 }) as u32).to_le_bytes(),
        );
        response.extend_from_slice(&entry.id.to_le_bytes());
        response.extend_from_slice(&entry.dataset.to_le_bytes());
        response.extend_from_slice(&entry.schema.to_le_bytes());
        response.extend_from_slice(&(result.generation as i64).to_le_bytes());
        response.push(status);
        response.push(u8::from(result.stale) | (u8::from(result.freshness_unknown) << 1));
        response.extend_from_slice(&[0, 0]);
        response.extend_from_slice(&(value.len() as u32).to_le_bytes());
        response.extend_from_slice(&value);
        if metadata {
            response.extend_from_slice(&result.source_read_unix_ms.unwrap_or(0).to_le_bytes());
            response.extend_from_slice(&result.snapshot_created_unix_ms.unwrap_or(0).to_le_bytes());
        }
    }
    (
        [
            ("content-type", "application/vnd.dcs.lookup"),
            ("x-dcs-cluster-id", store.manifest.cluster_id.as_str()),
        ],
        response,
    )
        .into_response()
}

#[cfg(test)]
mod corpus_tests {
    use super::*;

    fn valid() -> Vec<u8> {
        let mut bytes = b"DCL3".to_vec();
        bytes.extend([3, 0, 0, 0]);
        bytes.extend([0; 16]);
        bytes.extend(1_u32.to_le_bytes());
        bytes.extend(36_u32.to_le_bytes());
        bytes.extend(7_u32.to_le_bytes());
        bytes.extend(1_u32.to_le_bytes());
        bytes.extend(1_u32.to_le_bytes());
        bytes.extend([1, 0, 0, 0]);
        bytes.extend(0_i64.to_le_bytes());
        bytes.extend(8_u32.to_le_bytes());
        bytes.extend(i64::MIN.to_le_bytes());
        bytes
    }

    #[test]
    fn deterministic_binary_corpus_never_panics_or_accepts_truncated_envelopes() {
        let original = valid();
        assert!(parse(&original).is_ok());
        for end in 0..original.len() {
            assert!(parse(&original[..end]).is_err(), "truncation={end}");
        }
        let mut seed = 0x72e3_901a_6b41_d5c9_u64;
        for case in 0..20000 {
            let mut bytes = original.clone();
            for _ in 0..1 + case % 8 {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                let offset = seed as usize % bytes.len();
                bytes[offset] ^= (seed >> 32) as u8;
            }
            // Parsing valid mutations is legal; a panic is never legal.
            let _ = parse(&bytes);
        }
        for count in [0, MAX_BATCH_OPERATIONS as u32 + 1, u32::MAX] {
            let mut bytes = original.clone();
            bytes[24..28].copy_from_slice(&count.to_le_bytes());
            assert!(parse(&bytes).is_err());
        }
        let mut duplicate = original.clone();
        duplicate[24..28].copy_from_slice(&2_u32.to_le_bytes());
        duplicate.extend_from_slice(&original[28..]);
        assert!(parse(&duplicate).is_err(), "duplicate correlation ID");
    }
}
