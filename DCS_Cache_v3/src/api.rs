use crate::{
    contracts::{DATASETS, LookupOperation},
    runtime::{Runtime, RuntimeOptions},
    security::{self, Principal},
    snapshot::{self, Manifest},
    store::{LookupResult, LookupStatus, SourceData, Store},
};
use axum::{
    Json, Router,
    body::Body,
    extract::{DefaultBodyLimit, Path, Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, RwLock, atomic::Ordering},
};

pub const MAX_BATCH_OPERATIONS: usize = 1000;
#[derive(Clone)]
pub struct AppState {
    pub store: Arc<RwLock<Arc<Store>>>,
    pub data_dir: PathBuf,
    pub admin_token: Option<Arc<str>>,
    pub reload_lock: Arc<tokio::sync::Mutex<()>>,
    pub runtime: Arc<Runtime>,
}
impl AppState {
    pub fn new(data_dir: PathBuf, admin_token: Option<String>) -> Result<Self, String> {
        let temp = tempfile::tempdir().map_err(|e| e.to_string())?;
        let root = temp.path().to_path_buf();
        let runtime = Runtime::open(
            RuntimeOptions {
                policy: Default::default(),
                snapshot_root: root,
                sql: None,
                refresh_seconds: 0,
                peers: vec![],
                replication_token: None,
                reader_token: None,
                writer_token: None,
                min_free_bytes: 0,
                retention_seconds: 60,
                access_rules: vec![],
                refresh_policy: Default::default(),
                max_inflight: 256,
                request_timeout_seconds: 30,
                max_build_memory_bytes: 2147483648,
                min_records: Default::default(),
                max_drop_fraction: 1.,
                duplicate_policy: Default::default(),
            },
            Some(temp),
        )?;
        let (generation, identity) = runtime.reserve_local()?;
        let store = Store::build(
            SourceData::load(&data_dir)?,
            runtime.root(),
            generation,
            1,
            identity,
        )?;
        store.persist(runtime.root())?;
        runtime.observe_local_head(&store.manifest);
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
    pub(crate) fn current(&self) -> Arc<Store> {
        self.store.read().unwrap().clone()
    }
    pub fn principal(&self, headers: &HeaderMap) -> Result<Principal, ApiError> {
        security::authenticate(self, headers)
            .ok_or_else(|| error(StatusCode::UNAUTHORIZED, "valid bearer identity required"))
    }
    pub fn read_result(
        &self,
        principal: &Principal,
        operation: &LookupOperation,
        store: &Store,
    ) -> LookupResult {
        if !principal.has("reader") || !principal.dataset(operation.dataset_id()) {
            return LookupResult {
                dataset_id: operation.dataset_id(),
                generation: 0,
                status: LookupStatus::NotAuthorised,
                value: None,
                error: Some("dataset access denied".into()),
                stale: false,
                freshness_unknown: true,
                source_read_unix_ms: None,
                snapshot_created_unix_ms: None,
            };
        }
        if !self
            .runtime
            .options
            .policy
            .dataset_enabled(operation.dataset_id())
        {
            return LookupResult {
                dataset_id: operation.dataset_id(),
                generation: 0,
                status: LookupStatus::DatasetUnavailable,
                value: None,
                error: Some("dataset is disabled on this node".into()),
                stale: false,
                freshness_unknown: true,
                source_read_unix_ms: None,
                snapshot_created_unix_ms: None,
            };
        }
        let mut result = store.lookup(operation);
        if matches!(
            result.status,
            LookupStatus::DatasetUnavailable | LookupStatus::SchemaMismatch | LookupStatus::Failed
        ) {
            return result;
        }
        result.freshness_unknown = false;
        if let Some(sql) = &self.runtime.options.sql {
            result.freshness_unknown = sql.verification_age_ms()
                > self
                    .runtime
                    .options
                    .policy
                    .authority_max_age_seconds
                    .saturating_mul(1000);
            if let Some(head) = sql.latest.read().unwrap().as_ref()
                && let Some(meta) = head
                    .snapshots
                    .iter()
                    .find(|m| m.dataset_id == result.dataset_id)
            {
                result.stale = result.generation < meta.generation;
            }
        } else {
            if let Some(head) = self.runtime.local_head.read().unwrap().as_ref()
                && let Some(meta) = head
                    .snapshots
                    .iter()
                    .find(|m| m.dataset_id == result.dataset_id)
            {
                result.stale = result.generation < meta.generation;
            }
            result.freshness_unknown = self
                .runtime
                .local_verified
                .read()
                .unwrap()
                .is_none_or(|at| at.elapsed().as_secs() > 30);
        }
        result
    }
}
pub type ApiError = (StatusCode, Json<Value>);
pub fn error(status: StatusCode, message: &str) -> ApiError {
    (status, Json(json!({"error":message})))
}
async fn session(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let p = state.principal(&headers)?;
    Ok(Json(
        json!({"subject":p.subject,"roles":p.roles,"datasets":p.datasets}),
    ))
}
async fn resources(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let p = state.principal(&headers)?;
    if !p.has("administrator") {
        return Err(error(StatusCode::FORBIDDEN, "administrator required"));
    }
    Ok(Json(
        json!({"process":crate::memory::sample(),"mapped_bytes":state.current().manifest.snapshots.iter().map(|m|m.byte_length).sum::<u64>(),"lookup_requests":state.runtime.requests.load(Ordering::Relaxed),"lookups":state.runtime.lookups.load(Ordering::Relaxed),"lookup_errors":state.runtime.lookup_errors.load(Ordering::Relaxed),"build":state.runtime.build_diagnostics()}),
    ))
}
pub fn router(state: AppState) -> Router {
    Router::new()
        .route(
            "/health/live",
            get(|| async { Json(json!({"status":"live"})) }),
        )
        .route("/health/ready", get(readiness))
        .route("/health/cache", get(status))
        .route("/v1/datasets", get(status))
        .route("/v1/contracts", get(contract_metadata))
        .route("/v1/session", get(session))
        .route("/v1/admin/resources", get(resources))
        .route("/v1/catalogue", get(catalogue))
        .route("/v1/lookup", post(lookup))
        .route("/v1/lookups", post(batch))
        .route("/v1/wealth-clients/{account}/exists", get(wealth))
        .route("/v1/payment-frequency/{account}", get(payment))
        .route(
            "/v1/payment-frequency/{account}/exists",
            get(payment_exists),
        )
        .route("/v1/geo-locations/exists", get(geo_exists))
        .route("/v1/geo-locations/is-close-to", get(geo_close))
        .route("/v1/datasets/{id}/snapshots/{generation}", get(download))
        .route("/v1/admin/reload", post(reload))
        .route("/v1/admin/datasets/{id}/reload", post(dataset_reload))
        .route("/v1/admin/datasets/{id}/reset", post(dataset_reset))
        .route(
            "/v1/admin/datasets/{id}/items",
            post(create_item).put(update_item).delete(delete_item),
        )
        .route("/v1/admin/operations/{id}", get(operation))
        .route("/v1/admin/operations", get(operations))
        .route("/metrics", get(metrics))
        .merge(crate::web::router())
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            request_guard,
        ))
        .layer(DefaultBodyLimit::max(
            state.runtime.options.policy.max_request_bytes,
        ))
        .with_state(state)
}
async fn request_guard(
    State(state): State<AppState>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if request.uri().path() == "/health/live" {
        return next.run(request).await;
    }
    let telemetry = &state.runtime.telemetry;
    let route = if request.uri().path() == "/v1/lookups"
        || request.uri().path() == "/v1/lookup"
        || request.uri().path().starts_with("/v1/wealth-clients/")
        || request.uri().path().starts_with("/v1/payment-frequency/")
        || request.uri().path().starts_with("/v1/geo-locations/")
    {
        0
    } else if request.uri().path().starts_with("/v1/admin/") {
        1
    } else {
        2
    };
    if state.current().manifest.cluster_id.is_empty()
        && request.uri().path().starts_with("/v1/")
        && !matches!(
            request.uri().path(),
            "/v1/datasets" | "/v1/contracts" | "/v1/session" | "/v1/admin/resources"
        )
    {
        if let Err(error) = state.principal(request.headers()) {
            return error.into_response();
        }
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "cluster authority is not initialized",
        )
        .into_response();
    }
    let start = std::time::Instant::now();
    let Ok(_permit) = state.runtime.http_slots.clone().try_acquire_owned() else {
        telemetry.http_rejected.fetch_add(1, Ordering::Relaxed);
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "request capacity exhausted",
        )
        .into_response();
    };
    let _inflight = crate::telemetry::Inflight::enter(&telemetry.http_inflight);
    let response = match tokio::time::timeout(
        std::time::Duration::from_secs(state.runtime.options.request_timeout_seconds),
        next.run(request),
    )
    .await
    {
        Ok(response) => response,
        Err(_) => {
            telemetry.http_timeouts.fetch_add(1, Ordering::Relaxed);
            error(
                StatusCode::REQUEST_TIMEOUT,
                "request deadline exceeded; retry writes with the same Idempotency-Key",
            )
            .into_response()
        }
    };
    telemetry.http_duration[route].observe(start.elapsed());
    if response.status().is_server_error() {
        telemetry.http_failed.fetch_add(1, Ordering::Relaxed);
    }
    response
}
async fn contract_metadata(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let principal = state.principal(&headers)?;
    if !principal.has("reader") {
        return Err(error(StatusCode::FORBIDDEN, "reader permission required"));
    }
    let mut metadata: Value = serde_json::from_str(crate::contracts::SCHEMA_METADATA_JSON)
        .map_err(|_| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "compiled schema metadata invalid",
            )
        })?;
    if let Some(datasets) = metadata["datasets"].as_array_mut() {
        datasets.retain(|d| {
            d["dataset_id"]
                .as_u64()
                .is_some_and(|id| principal.dataset(id as u32))
        });
    }
    Ok(Json(metadata))
}
fn read_ready(state: &AppState, store: &Store) -> bool {
    !store.manifest.cluster_id.is_empty()
        && DATASETS.iter().all(|d| {
            !state.runtime.options.policy.dataset_required(d.id)
                || (state.runtime.options.policy.dataset_enabled(d.id)
                    && store.snapshot(d.id).is_some())
        })
}
async fn readiness(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let compact = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|value| {
            value
                .split(',')
                .any(|mime| mime.trim() == "application/vnd.dcs.health+json")
        });
    let body = if compact {
        let principal = state.principal(&headers)?;
        if !principal.has("reader") {
            return Err(error(StatusCode::FORBIDDEN, "reader permission required"));
        }
        let store = state.current();
        Json(
            json!({"read_ready":read_ready(&state,&store),"cluster_id":if store.manifest.cluster_id.is_empty(){None}else{Some(store.manifest.cluster_id.as_str())}}),
        )
    } else {
        status(State(state), headers).await?
    };
    let code = if body.0["read_ready"] == true {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    Ok((code, body).into_response())
}
async fn status(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let principal = state.principal(&headers)?;
    if !principal.has("reader") {
        return Err(error(StatusCode::FORBIDDEN, "reader permission required"));
    }
    let store = state.current();
    let counts = store.counts();
    let sql = state.runtime.options.sql.as_ref();
    let now = snapshot::now_ms();
    let (authority_age_ms, authority_verified, committed) = if let Some(sql) = sql {
        let age = sql.verification_age_ms();
        (
            (age != u64::MAX).then_some(age),
            age <= state
                .runtime
                .options
                .policy
                .authority_max_age_seconds
                .saturating_mul(1000),
            sql.latest.read().unwrap().clone(),
        )
    } else {
        let age = state
            .runtime
            .local_verified
            .read()
            .unwrap()
            .map(|at| at.elapsed().as_millis().min(u64::MAX as u128) as u64);
        (
            age,
            age.is_some_and(|age| age <= 30000),
            state.runtime.local_head.read().unwrap().clone(),
        )
    };
    let committed = committed.filter(|m| m.cluster_id == store.manifest.cluster_id);
    let read_ready = read_ready(&state, &store);
    let datasets=DATASETS.iter().zip(counts).filter(|(d,_)|principal.dataset(d.id)).map(|(d,count)|{
        let enabled=state.runtime.options.policy.dataset_enabled(d.id);
        let meta=store.snapshot(d.id).filter(|_|enabled).map(|s|&s.meta);
        let active_generation=meta.map(|m|m.generation).unwrap_or(0);
        let committed_generation=committed.as_ref().and_then(|m|m.snapshots.iter().find(|m|m.dataset_id==d.id)).map(|m|m.generation);
        let fallback=meta.is_some()&&committed_generation.is_some_and(|generation|active_generation<generation);
        let freshness=state.runtime.options.policy.freshness(d.id,meta.map(|m|m.source_read_unix_ms).unwrap_or(0),now);
        let mut reasons=Vec::new();
        if enabled&&meta.is_none() {reasons.push("dataset_unavailable");}
        if enabled&&!authority_verified {reasons.push("authority_unverified");}
        if fallback {reasons.push("behind_committed");}
        if enabled&&meta.is_some()&&freshness.desired_freshness_seconds.is_some() {
            match freshness.within_desired_freshness {Some(false)=>reasons.push("source_too_old"),None=>reasons.push("source_age_unknown"),Some(true)=>{}}
        }
        json!({"contract":d,"enabled":enabled,"readiness_required":state.runtime.options.policy.dataset_required(d.id),"record_count":meta.map(|_|count),"generation":active_generation,"active_generation":active_generation,"committed_generation":committed_generation,"fallback":fallback,"availability":if !enabled{"disabled"}else if meta.is_some(){"available"}else{"unavailable"},"degraded":!reasons.is_empty(),"degradation_reasons":reasons,"snapshot_bytes":meta.map(|m|m.byte_length),"snapshot_age_ms":meta.map(|m|now.saturating_sub(m.created_unix_ms)),"freshness":freshness,"source_timeout_seconds":state.runtime.options.policy.source_timeout_seconds(d.id),"resource_class":state.runtime.options.policy.dataset_overrides.get(&d.id).and_then(|p|p.resource_class.as_deref()),"build_memory_budget_bytes":state.runtime.options.policy.build_memory_bytes(d.id).unwrap_or(state.runtime.options.max_build_memory_bytes),"retention_seconds":state.runtime.options.policy.retention_seconds(d.id,state.runtime.options.retention_seconds),"schema_version":d.schema_version,"sha256":meta.map(|m|&m.sha256)})
    }).collect::<Vec<_>>();
    let degraded =
        !read_ready || !authority_verified || datasets.iter().any(|d| d["degraded"] == true);
    let cluster_id = (!store.manifest.cluster_id.is_empty()).then_some(&store.manifest.cluster_id);
    Ok(Json(
        json!({"status":if read_ready{"ready"}else{"not_ready"},"mode":if sql.is_some(){"sql-cluster"}else{"standalone"},"cluster_id":cluster_id,
        "read_ready":read_ready,"degraded":degraded,"authoritative_metadata_verified":authority_verified,"authority_verification_age_ms":authority_age_ms,
        "generation":store.generation,"loaded_unix_ms":store.loaded_unix_ms,"generation_scope":"cluster","source_freshness":"snapshot-age-reported",
        "node":sql.map(|s|s.node.clone()),"is_leader":sql.map(|s|s.is_leader.load(Ordering::Acquire)),"epoch":sql.map(|s|s.epoch.load(Ordering::Acquire)),
        "leader_url":sql.and_then(|s|s.leader_url.read().unwrap().clone()),"mutation_available":sql.is_some_and(|s|s.verification_age_ms()<state.runtime.options.policy.lease_check_timeout_seconds.saturating_mul(1000)&&(s.is_leader.load(Ordering::Acquire)||s.leader_url.read().unwrap().is_some())),
        "last_error":*state.runtime.last_error.read().unwrap(),"build":state.runtime.build_diagnostics(),"retention":*state.runtime.retention_status.read().unwrap(),
        "mapped_bytes":store.manifest.snapshots.iter().map(|m|m.byte_length).sum::<u64>(),
        "datasets":datasets }),
    ))
}
async fn catalogue(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let principal = state.principal(&headers)?;
    if !principal.has("reader") {
        return Err(error(StatusCode::FORBIDDEN, "reader permission required"));
    }
    let store = state.current();
    let (manifest, verified) = if let Some(sql) = &state.runtime.options.sql {
        (
            sql.latest
                .read()
                .unwrap()
                .clone()
                .unwrap_or_else(|| store.manifest.clone()),
            sql.verified_ms.load(Ordering::Acquire),
        )
    } else {
        let head = state
            .runtime
            .local_head
            .read()
            .unwrap()
            .clone()
            .unwrap_or_else(|| store.manifest.clone());
        let elapsed = state
            .runtime
            .local_verified
            .read()
            .unwrap()
            .map(|at| at.elapsed().as_millis() as u64)
            .unwrap_or(snapshot::now_ms());
        (head, snapshot::now_ms().saturating_sub(elapsed))
    };
    let age = state
        .runtime
        .options
        .sql
        .as_ref()
        .map(|s| s.verification_age_ms())
        .unwrap_or_else(|| snapshot::now_ms().saturating_sub(verified));
    let known_nodes = state.runtime.peer_directory.availability(
        &state.runtime.peer_urls(),
        std::time::Duration::from_secs(state.runtime.options.policy.peer_knowledge_ttl_seconds),
        std::time::Duration::from_secs(state.runtime.options.policy.retry_min_seconds),
        |id| principal.dataset(id) && state.runtime.options.policy.dataset_enabled(id),
    );
    Ok(Json(
        json!({"cluster_id":manifest.cluster_id,"verified_unix_ms":verified,"verification_age_ms":age.min(i64::MAX as u64),"verified":verified>0,"known_nodes":known_nodes,
        "datasets":manifest.snapshots.iter().filter(|m|principal.dataset(m.dataset_id)&&state.runtime.options.policy.dataset_enabled(m.dataset_id)).map(|m|json!({"dataset_id":m.dataset_id,"generation":m.generation,"schema_version":m.schema_version,"active_generation":store.snapshot(m.dataset_id).map(|s| s.meta.generation).unwrap_or(0),"snapshot":m})).collect::<Vec<_>>() }),
    ))
}
async fn lookup(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(op): Json<LookupOperation>,
) -> Result<Json<LookupResult>, ApiError> {
    let principal = state.principal(&headers)?;
    state.runtime.requests.fetch_add(1, Ordering::Relaxed);
    state.runtime.lookups.fetch_add(1, Ordering::Relaxed);
    let result = state.read_result(&principal, &op, &state.current());
    state.runtime.telemetry.outcome(&result);
    if !matches!(result.status, LookupStatus::Found | LookupStatus::NotFound) {
        state.runtime.lookup_errors.fetch_add(1, Ordering::Relaxed);
    }
    Ok(Json(result))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BatchRequest {
    operations: Vec<LookupOperation>,
    #[serde(default)]
    min_preferred_generations: crate::routing::Preferences,
    #[serde(default)]
    schema_versions: std::collections::BTreeMap<u32, u32>,
}
#[derive(Deserialize)]
struct PeerLookupResponse {
    cluster_id: String,
    results: Vec<LookupResult>,
}
pub(crate) fn routing_preferences(
    state: &AppState,
    mut preferences: crate::routing::Preferences,
) -> crate::routing::Preferences {
    let current = state.current();
    for meta in &current.manifest.snapshots {
        let preferred = preferences.entry(meta.dataset_id).or_default();
        *preferred = (*preferred).max(meta.generation);
    }
    let head = state
        .runtime
        .options
        .sql
        .as_ref()
        .and_then(|sql| sql.latest.read().unwrap().clone())
        .or_else(|| state.runtime.local_head.read().unwrap().clone());
    if let Some(head) = head {
        for meta in head.snapshots {
            let preferred = preferences.entry(meta.dataset_id).or_default();
            *preferred = (*preferred).max(meta.generation);
        }
    }
    preferences
}
async fn batch(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    if headers
        .get(header::CONTENT_TYPE)
        .is_some_and(|v| v.as_bytes().starts_with(b"application/vnd.dcs.lookup"))
    {
        return crate::protocol::handle(&state, &headers, &body).await;
    }
    let request: BatchRequest = match serde_json::from_slice(&body) {
        Ok(r) => r,
        Err(_) => {
            return error(StatusCode::UNPROCESSABLE_ENTITY, "malformed lookup request")
                .into_response();
        }
    };
    if request.operations.is_empty()
        || request.operations.len() > state.runtime.options.policy.max_batch_operations
    {
        return error(
            StatusCode::BAD_REQUEST,
            "operation count exceeds configured batch bounds",
        )
        .into_response();
    }
    if !crate::routing::validate(&request.min_preferred_generations) {
        return error(
            StatusCode::BAD_REQUEST,
            "generation preferences require known dataset IDs and nonnegative Int64 generations",
        )
        .into_response();
    }
    if request.schema_versions.iter().any(|(id, version)| {
        crate::contracts::dataset(*id).is_none() || *version == 0 || *version > 65535
    }) {
        return error(StatusCode::BAD_REQUEST, "invalid schema preferences").into_response();
    }
    let principal = match state.principal(&headers) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    if !state
        .runtime
        .fits_lookup_response(request.operations.iter().map(|op| {
            (
                op.dataset_id(),
                op.returns_value() && principal.has("reader") && principal.dataset(op.dataset_id()),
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
    let preferences = routing_preferences(&state, request.min_preferred_generations.clone());
    state.runtime.requests.fetch_add(1, Ordering::Relaxed);
    state
        .runtime
        .lookups
        .fetch_add(request.operations.len() as u64, Ordering::Relaxed);
    let mut results: Vec<_> = request
        .operations
        .iter()
        .map(|op| state.read_result(&principal, op, &store))
        .collect();
    for result in &mut results {
        let schema = request
            .schema_versions
            .get(&result.dataset_id)
            .copied()
            .unwrap_or(1);
        if result.status != LookupStatus::NotAuthorised
            && crate::contracts::decoder(result.dataset_id, schema).is_none()
        {
            result.status = LookupStatus::SchemaMismatch;
            result.value = None;
            result.error = Some("unsupported schema decoder".into());
        }
        crate::routing::apply_preference(result, &preferences);
    }
    let operations = request
        .operations
        .into_iter()
        .zip(&results)
        .map(|(operation, result)| {
            if result.status == LookupStatus::SchemaMismatch {
                None
            } else {
                Some(operation)
            }
        })
        .collect::<Vec<_>>();
    resolve_groups(&state, &headers, &operations, &mut results, &preferences).await;
    state.runtime.lookup_errors.fetch_add(
        results
            .iter()
            .filter(|r| !matches!(r.status, LookupStatus::Found | LookupStatus::NotFound))
            .count() as u64,
        Ordering::Relaxed,
    );
    for result in &results {
        state.runtime.telemetry.outcome(result);
    }
    (
        [("X-Dcs-Cluster-Id", store.manifest.cluster_id.as_str())],
        Json(json!({"cluster_id":store.manifest.cluster_id,"results":results})),
    )
        .into_response()
}
pub(crate) async fn resolve_groups(
    state: &AppState,
    headers: &HeaderMap,
    operations: &[Option<LookupOperation>],
    results: &mut [LookupResult],
    preferences: &crate::routing::Preferences,
) {
    if operations.len() != results.len() {
        return;
    }
    if headers.contains_key("x-dcs-read-hop") {
        return;
    }
    let peers = state.runtime.peer_urls();
    if peers.is_empty() {
        return;
    }
    let mut groups = std::collections::BTreeMap::<String, Vec<usize>>::new();
    for dataset in DATASETS.iter().map(|d| d.id) {
        if !state.runtime.options.policy.dataset_enabled(dataset) {
            continue;
        }
        let eligible = results.iter().any(|result| {
            result.dataset_id == dataset
                && (result.stale || result.status == LookupStatus::DatasetUnavailable)
                && !matches!(
                    result.status,
                    LookupStatus::NotAuthorised | LookupStatus::InvalidKey
                )
        });
        if !eligible {
            continue;
        }
        let current = results
            .iter()
            .filter(|result| result.dataset_id == dataset)
            .map(|result| result.generation)
            .min()
            .unwrap_or(0);
        let Some(peer) = state.runtime.peer_directory.choose(
            &peers,
            dataset,
            preferences.get(&dataset).copied().unwrap_or(0),
            current,
            std::time::Duration::from_secs(state.runtime.options.policy.peer_knowledge_ttl_seconds),
            std::time::Duration::from_secs(state.runtime.options.policy.retry_min_seconds),
        ) else {
            continue;
        };
        groups
            .entry(peer)
            .or_default()
            .extend(
                operations
                    .iter()
                    .enumerate()
                    .filter_map(|(index, operation)| {
                        operation
                            .as_ref()
                            .filter(|operation| {
                                operation.dataset_id() == dataset
                                    && !matches!(
                                        results[index].status,
                                        LookupStatus::NotAuthorised | LookupStatus::InvalidKey
                                    )
                            })
                            .map(|_| index)
                    }),
            );
    }
    let cluster = state.current().manifest.cluster_id.clone();
    let work = async {
        use futures_util::StreamExt;
        let mut pending = futures_util::stream::FuturesUnordered::new();
        for (peer, indices) in groups {
            if indices.is_empty() {
                continue;
            }
            let requested_preferences = indices
                .iter()
                .filter_map(|index| operations[*index].as_ref())
                .map(|operation| {
                    (
                        operation.dataset_id(),
                        preferences
                            .get(&operation.dataset_id())
                            .copied()
                            .unwrap_or(0),
                    )
                })
                .collect::<crate::routing::Preferences>();
            let wire_operations = indices
                .iter()
                .map(|index| operations[*index].as_ref().unwrap())
                .collect::<Vec<_>>();
            let schemas = wire_operations
                .iter()
                .map(|op| {
                    let id = op.dataset_id();
                    (
                        id,
                        crate::contracts::dataset(id).unwrap().decoders[0].schema_version,
                    )
                })
                .collect::<std::collections::BTreeMap<_, _>>();
            let mut packet = json!({"operations":wire_operations,"min_preferred_generations":requested_preferences});
            if schemas.values().any(|schema| *schema != 1) {
                packet["schema_versions"] = json!(schemas);
            }
            let packet = serde_json::to_vec(&packet).unwrap();
            if packet.len() > state.runtime.options.policy.max_request_bytes {
                continue;
            }
            pending.push(async move {
                let response = forward_lookup_to(state, headers, &packet, false, &peer).await;
                (peer, indices, response)
            });
        }
        while let Some((peer, indices, response)) = pending.next().await {
            let Some(bytes) = response else {
                continue;
            };
            let candidate = (|| {
                let response: PeerLookupResponse = serde_json::from_slice(&bytes).ok()?;
                if response.cluster_id != cluster {
                    return None;
                }
                let fresh = response.results;
                if fresh.len() != indices.len()
                    || fresh.iter().zip(&indices).any(|(result, index)| {
                        let needs_value = operations[*index]
                            .as_ref()
                            .is_some_and(|op| op.returns_value())
                            && result.status == LookupStatus::Found;
                        needs_value != result.value.is_some()
                    })
                {
                    return None;
                }
                let mut local = indices
                    .iter()
                    .map(|index| results[*index].clone())
                    .collect::<Vec<_>>();
                let hints = crate::routing::candidate_hints(&local, &fresh)?;
                crate::routing::merge(&mut local, fresh, preferences);
                Some((local, hints))
            })();
            if let Some((local, hints)) = candidate {
                if !hints.is_empty() {
                    state.runtime.peer_directory.observe(&peer, hints);
                }
                for (index, result) in indices.into_iter().zip(local) {
                    results[index] = result;
                }
            } else {
                state.runtime.peer_directory.failed(&peer);
            }
        }
    };
    let _ = tokio::time::timeout(
        std::time::Duration::from_millis(state.runtime.options.policy.peer_read_timeout_ms),
        work,
    )
    .await;
}
pub async fn forward_lookup(
    state: &AppState,
    headers: &HeaderMap,
    body: &[u8],
    binary: bool,
) -> Option<Vec<u8>> {
    let peer = state.runtime.peer_urls().into_iter().next()?;
    forward_lookup_to(state, headers, body, binary, &peer).await
}
async fn forward_lookup_to(
    state: &AppState,
    headers: &HeaderMap,
    body: &[u8],
    binary: bool,
    peer: &str,
) -> Option<Vec<u8>> {
    if headers.contains_key("x-dcs-read-hop") {
        return None;
    }
    let mut visit = crate::routing::PeerVisit::new(&state.runtime.peer_directory, peer);
    let mut attempt = crate::telemetry::PeerAttempt::new(&state.runtime.telemetry, 0);
    let mut request = state
        .runtime
        .peer_client
        .post(format!("{}/v1/lookups", peer.trim_end_matches('/')))
        .timeout(std::time::Duration::from_millis(
            state.runtime.options.policy.peer_read_timeout_ms,
        ))
        .header(
            "content-type",
            if binary {
                "application/vnd.dcs.lookup"
            } else {
                "application/json"
            },
        )
        .header("x-dcs-read-hop", "1")
        .body(body.to_vec());
    if let Some(auth) = headers.get("authorization") {
        request = request.header("authorization", auth);
    }
    let response = request.send().await.ok()?;
    if !response.status().is_success()
        || response.headers().get("x-dcs-cluster-id")?.to_str().ok()?
            != state.current().manifest.cluster_id
    {
        return None;
    }
    let body = bounded_peer_body(response, state.runtime.options.policy.max_response_bytes)
        .await
        .ok();
    if body.is_some() {
        attempt.succeed();
        visit.succeed();
    }
    body
}
pub(crate) async fn bounded_peer_body(
    response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, String> {
    if response.content_length().is_some_and(|n| n > limit as u64) {
        return Err("peer body exceeds limit".into());
    }
    use futures_util::TryStreamExt;
    let mut stream = response.bytes_stream();
    let mut data = Vec::new();
    while let Some(chunk) = stream
        .try_next()
        .await
        .map_err(|_| "peer response failed")?
    {
        if chunk.len() > limit.saturating_sub(data.len()) {
            return Err("peer body exceeds limit".into());
        }
        data.extend_from_slice(&chunk);
    }
    Ok(data)
}
async fn direct(
    state: AppState,
    headers: HeaderMap,
    op: LookupOperation,
) -> Result<Json<LookupResult>, ApiError> {
    let principal = state.principal(&headers)?;
    if !state.runtime.fits_lookup_response([(
        op.dataset_id(),
        op.returns_value() && principal.has("reader") && principal.dataset(op.dataset_id()),
    )]) {
        state
            .runtime
            .telemetry
            .response_budget_rejected
            .fetch_add(1, Ordering::Relaxed);
        return Err(error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "lookup response budget exceeded",
        ));
    }
    state.runtime.requests.fetch_add(1, Ordering::Relaxed);
    state.runtime.lookups.fetch_add(1, Ordering::Relaxed);
    let result = state.read_result(&principal, &op, &state.current());
    state.runtime.telemetry.outcome(&result);
    if !matches!(result.status, LookupStatus::Found | LookupStatus::NotFound) {
        state.runtime.lookup_errors.fetch_add(1, Ordering::Relaxed);
    }
    Ok(Json(result))
}
fn legacy_operation(dataset: u32, opcode: u8, key: &[u8]) -> Result<LookupOperation, ApiError> {
    LookupOperation::decode_binary(dataset, opcode, key).ok_or_else(|| {
        error(
            StatusCode::NOT_FOUND,
            "legacy route has no registered operation binding",
        )
    })
}
async fn wealth(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(a): Path<i64>,
) -> Result<Json<LookupResult>, ApiError> {
    direct(s, headers, legacy_operation(1, 1, &a.to_le_bytes())?).await
}
async fn payment(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(a): Path<i64>,
) -> Result<Json<LookupResult>, ApiError> {
    direct(s, headers, legacy_operation(3, 2, &a.to_le_bytes())?).await
}
async fn payment_exists(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(a): Path<i64>,
) -> Result<Json<LookupResult>, ApiError> {
    direct(s, headers, legacy_operation(3, 1, &a.to_le_bytes())?).await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GeoExists {
    latitude: f64,
    longitude: f64,
    accurate: bool,
}
async fn geo_exists(
    State(s): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<GeoExists>,
) -> Result<Json<LookupResult>, ApiError> {
    let mut key = [0u8; 17];
    key[..8].copy_from_slice(&q.latitude.to_le_bytes());
    key[8..16].copy_from_slice(&q.longitude.to_le_bytes());
    key[16] = u8::from(q.accurate);
    direct(s, headers, legacy_operation(2, 1, &key)?).await
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct GeoClose {
    latitude: f64,
    longitude: f64,
    distance_metres: f64,
}
async fn geo_close(
    State(s): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<GeoClose>,
) -> Result<Json<LookupResult>, ApiError> {
    let mut key = [0u8; 24];
    key[..8].copy_from_slice(&q.latitude.to_le_bytes());
    key[8..16].copy_from_slice(&q.longitude.to_le_bytes());
    key[16..].copy_from_slice(&q.distance_metres.to_le_bytes());
    direct(s, headers, legacy_operation(2, 3, &key)?).await
}

async fn reload(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    if !headers.contains_key("authorization") {
        return Err(error(
            StatusCode::UNAUTHORIZED,
            "administrator bearer token required",
        ));
    }
    let principal = state.principal(&headers)?;
    if !principal.has("administrator") {
        return Err(error(
            StatusCode::FORBIDDEN,
            "administrator permission required",
        ));
    }
    if !DATASETS.iter().all(|d| principal.dataset(d.id)) {
        return Err(error(
            StatusCode::FORBIDDEN,
            "global reload requires all dataset permissions",
        ));
    }
    let generation = state.rebuild(None).await.map_err(|e| {
        error(
            if e.contains("already running") {
                StatusCode::CONFLICT
            } else {
                StatusCode::UNPROCESSABLE_ENTITY
            },
            "reload failed; active data retained",
        )
    })?;
    Ok(Json(json!({"status":"active","generation":generation})))
}
async fn admin_action(
    state: AppState,
    headers: HeaderMap,
    id: u32,
    action: &str,
    payload: Value,
) -> Result<Response, ApiError> {
    if crate::contracts::dataset(id).is_none() {
        return Err(error(StatusCode::NOT_FOUND, "unknown dataset"));
    }
    let principal = state.principal(&headers)?;
    let required = if matches!(action, "reload" | "reset") {
        "administrator"
    } else {
        "dataset_writer"
    };
    if !principal.has(required) || !principal.dataset(id) {
        return Err(error(StatusCode::FORBIDDEN, "dataset operation denied"));
    }
    if !state.runtime.options.policy.dataset_enabled(id) {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "dataset is disabled on this node",
        ));
    }
    let key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .filter(|s| !s.is_empty() && s.len() <= 200)
        .ok_or_else(|| {
            error(
                StatusCode::BAD_REQUEST,
                "Idempotency-Key header required (1..200 bytes)",
            )
        })?;
    if let Some(sql) = &state.runtime.options.sql {
        if !sql.is_leader.load(Ordering::Acquire) {
            let _ = sql.lease().await;
        }
        if !sql.is_leader.load(Ordering::Acquire) {
            if headers.contains_key("x-dcs-forward-hop") {
                return Err(error(StatusCode::SERVICE_UNAVAILABLE, "writer unavailable"));
            }
            let leader = sql
                .leader_url
                .read()
                .unwrap()
                .clone()
                .ok_or_else(|| error(StatusCode::SERVICE_UNAVAILABLE, "writer unavailable"))?;
            let path = if matches!(action, "reload" | "reset") {
                format!("/v1/admin/datasets/{id}/{action}")
            } else {
                format!("/v1/admin/datasets/{id}/items")
            };
            let method = match action {
                "create" => reqwest::Method::POST,
                "update" => reqwest::Method::PUT,
                "delete" => reqwest::Method::DELETE,
                _ => reqwest::Method::POST,
            };
            let mut attempt = crate::telemetry::PeerAttempt::new(&state.runtime.telemetry, 1);
            let mut request = state
                .runtime
                .peer_client
                .request(method, format!("{}{path}", leader.trim_end_matches('/')))
                .timeout(std::time::Duration::from_secs(
                    state.runtime.options.policy.peer_write_timeout_seconds,
                ))
                .header("idempotency-key", key)
                .header("x-dcs-forward-hop", "1")
                .json(&payload);
            if let Some(auth) = headers.get("authorization") {
                request = request.header("authorization", auth);
            }
            let response = request
                .send()
                .await
                .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, "writer forwarding failed"))?;
            let status = response.status();
            let bytes =
                bounded_peer_body(response, state.runtime.options.policy.max_response_bytes)
                    .await
                    .map_err(|_| {
                        error(
                            StatusCode::BAD_GATEWAY,
                            "invalid or oversized writer response",
                        )
                    })?;
            if !status.is_server_error() {
                attempt.succeed();
            }
            return Ok(
                (status, [(header::CONTENT_TYPE, "application/json")], bytes).into_response(),
            );
        }
        let result = sql
            .apply(&principal.subject, key, id, action, &payload)
            .await
            .map_err(|e| {
                tracing::warn!("SQL operation did not return a confirmed outcome");
                error(
                    if e.contains("Idempotency key conflict") {
                        StatusCode::CONFLICT
                    } else if e.contains("Invalid")||e.contains("required")||e.contains("support")||e.contains("PRIMARY KEY")||e.contains("not found"){StatusCode::UNPROCESSABLE_ENTITY}else{StatusCode::SERVICE_UNAVAILABLE},
                    "operation outcome unavailable or rejected; retry an uncertain outcome with the same Idempotency-Key",
                )
            })?;
        return Ok((StatusCode::ACCEPTED, Json(result)).into_response());
    }
    if !matches!(action, "reload" | "reset") {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            "SQL authority required for mutations",
        ));
    }
    let result = state.local_intent(&principal.subject, key, id, action)?;
    Ok((StatusCode::ACCEPTED, Json(result)).into_response())
}
async fn dataset_reload(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<u32>,
) -> Result<Response, ApiError> {
    admin_action(s, headers, id, "reload", json!({})).await
}
async fn dataset_reset(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<u32>,
) -> Result<Response, ApiError> {
    admin_action(s, headers, id, "reset", json!({})).await
}
async fn create_item(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<u32>,
    Json(p): Json<Value>,
) -> Result<Response, ApiError> {
    admin_action(s, headers, id, "create", p).await
}
async fn update_item(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<u32>,
    Json(p): Json<Value>,
) -> Result<Response, ApiError> {
    admin_action(s, headers, id, "update", p).await
}
async fn delete_item(
    State(s): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<u32>,
    Json(p): Json<Value>,
) -> Result<Response, ApiError> {
    admin_action(s, headers, id, "delete", p).await
}
async fn operation(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<uuid::Uuid>,
) -> Result<Json<Value>, ApiError> {
    let p = state.principal(&headers)?;
    if !p.has("dataset_writer") && !p.has("administrator") {
        return Err(error(StatusCode::FORBIDDEN, "operation status denied"));
    }
    let mut value = if let Some(sql) = &state.runtime.options.sql {
        sql.operation(id, &p.subject, p.has("administrator"))
            .await
            .map_err(|message| {
                if message == "operation not found" {
                    error(StatusCode::NOT_FOUND, "operation not found")
                } else {
                    error(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "operation catalogue unavailable",
                    )
                }
            })?
    } else {
        state.local_operation(id, &p.subject, p.has("administrator"))?
    };
    if value["dataset_id"]
        .as_u64()
        .is_some_and(|id| !p.dataset(id as u32))
    {
        return Err(error(
            StatusCode::FORBIDDEN,
            "operation dataset access denied",
        ));
    }
    mark_activation(&state.current(), &mut value);
    Ok(Json(value))
}
fn mark_activation(current: &Store, value: &mut Value) {
    if value["state"] == "committed"
        && let Some(id) = value["dataset_id"]
            .as_u64()
            .and_then(|id| u32::try_from(id).ok())
            .filter(|id| crate::contracts::dataset(*id).is_some())
    {
        let active = current.snapshot(id).map(|s| s.meta.generation).unwrap_or(0);
        value["active_generation"] = json!(active);
        value["state"] = json!(if value["activation_generation"]
            .as_u64()
            .is_some_and(|g| active >= g)
        {
            "active"
        } else {
            "committed-not-active"
        });
    }
}
async fn operations(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let p = state.principal(&headers)?;
    if !p.has("administrator") {
        return Err(error(StatusCode::FORBIDDEN, "administrator required"));
    }
    let mut operations = if let Some(sql) = &state.runtime.options.sql {
        sql.operations().await.map_err(|_| {
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "operation catalogue unavailable",
            )
        })?
    } else {
        state.local_operations().map_err(|_| {
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                "operation history unavailable",
            )
        })?
    };
    let current = state.current();
    for value in &mut operations {
        mark_activation(&current, value);
    }
    Ok(Json(
        json!({"build":state.runtime.build_diagnostics(),"operations":operations.into_iter().filter(|o|o["dataset_id"].as_u64().is_some_and(|id|p.dataset(id as u32))).collect::<Vec<_>>()}),
    ))
}
async fn download(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, generation)): Path<(u32, u64)>,
) -> Result<Response, ApiError> {
    let p = state.principal(&headers)?;
    if (!p.has("replication") && !p.has("administrator")) || !p.dataset(id) {
        return Err(error(
            StatusCode::FORBIDDEN,
            "full snapshot permission required",
        ));
    }
    let current = state.current();
    let mut manifests = vec![current.manifest.clone()];
    if let Ok(file) = std::fs::File::open(state.runtime.root().join("previous.json"))
        && let Ok(m) = serde_json::from_reader::<_, Manifest>(file)
    {
        manifests.push(m);
    }
    if let Ok(file) = std::fs::File::open(state.runtime.root().join("fallback.json"))
        && let Ok(m) = serde_json::from_reader::<_, Manifest>(file)
    {
        manifests.push(m);
    }
    let meta = manifests
        .iter()
        .flat_map(|m| m.snapshots.iter())
        .find(|m| m.dataset_id == id && m.generation == generation)
        .ok_or_else(|| error(StatusCode::NOT_FOUND, "snapshot unavailable on this node"))?;
    let file = tokio::fs::File::open(
        snapshot::safe_path(state.runtime.root(), &meta.file)
            .map_err(|_| error(StatusCode::BAD_REQUEST, "invalid path"))?,
    )
    .await
    .map_err(|_| error(StatusCode::NOT_FOUND, "snapshot unavailable"))?;
    let permit = state
        .runtime
        .download_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            state
                .runtime
                .telemetry
                .download_rejected
                .fetch_add(1, Ordering::Relaxed);
            error(
                StatusCode::TOO_MANY_REQUESTS,
                "snapshot transfer capacity exhausted",
            )
        })?;
    use futures_util::StreamExt;
    let budget = state.runtime.transfer_budget.clone();
    let runtime = state.runtime.clone();
    let stream = tokio_util::io::ReaderStream::new(file).then(move |chunk| {
        let budget = budget.clone();
        let runtime = runtime.clone();
        let _ = &permit;
        async move {
            if let Ok(bytes) = &chunk {
                budget.acquire(bytes.len()).await;
                runtime
                    .telemetry
                    .replication_sent
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
            }
            chunk
        }
    });
    Ok((
        [
            (header::CONTENT_TYPE, "application/octet-stream"),
            (header::CONTENT_LENGTH, &meta.byte_length.to_string()),
            (header::ETAG, &format!("\"{}\"", meta.sha256)),
        ],
        Body::from_stream(stream),
    )
        .into_response())
}
async fn metrics(State(state): State<AppState>, headers: HeaderMap) -> Result<Response, ApiError> {
    let p = state.principal(&headers)?;
    if !p.has("reader") {
        return Err(error(StatusCode::FORBIDDEN, "reader required"));
    }
    let current = state.current();
    let bytes = current
        .manifest
        .snapshots
        .iter()
        .map(|m| m.byte_length)
        .sum::<u64>();
    let mut text = format!(
        "dcs_lookup_requests_total {}\ndcs_lookups_total {}\ndcs_lookup_errors_total {}\ndcs_snapshot_mapped_bytes {}\ndcs_uptime_seconds {}\n",
        state.runtime.requests.load(Ordering::Relaxed),
        state.runtime.lookups.load(Ordering::Relaxed),
        state.runtime.lookup_errors.load(Ordering::Relaxed),
        bytes,
        state.runtime.started.elapsed().as_secs()
    );
    text.push_str(&state.runtime.telemetry.render());
    text.push_str(&format!(
        "dcs_process_start_time_seconds {}\n",
        state.runtime.started_unix_ms as f64 / 1000.
    ));
    text.push_str(&format!(
        "dcs_http_slots_available {}\ndcs_download_slots_available {}\n",
        state.runtime.http_slots.available_permits(),
        state.runtime.download_slots.available_permits()
    ));
    let sql = state.runtime.options.sql.as_ref();
    text.push_str(&format!("dcs_sql_enabled {}\n", u8::from(sql.is_some())));
    if let Some(sql) = sql {
        text.push_str(&format!(
            "dcs_authority_age_seconds {}\ndcs_authority_epoch {}\ndcs_is_leader {}\n",
            sql.verification_age_ms() as f64 / 1000.,
            sql.epoch.load(Ordering::Acquire),
            u8::from(sql.is_leader.load(Ordering::Acquire))
        ));
    }
    let head = sql
        .and_then(|s| s.latest.read().unwrap().clone())
        .or_else(|| state.runtime.local_head.read().unwrap().clone());
    let now = snapshot::now_ms();
    for dataset in crate::contracts::DATASETS {
        if !p.dataset(dataset.id) {
            continue;
        }
        let meta = current.snapshot(dataset.id).map(|snapshot| &snapshot.meta);
        let enabled = state.runtime.options.policy.dataset_enabled(dataset.id);
        let required = state.runtime.options.policy.dataset_required(dataset.id);
        let label = format!("dataset=\"{}\"", dataset.id);
        text.push_str(&state.runtime.telemetry.render_dataset(dataset.id));
        let committed = head
            .as_ref()
            .and_then(|h| h.snapshots.iter().find(|m| m.dataset_id == dataset.id))
            .map(|m| m.generation);
        let generation = meta.map_or(0, |m| m.generation);
        let behind = committed.is_some_and(|g| g > generation);
        text.push_str(&format!("dcs_dataset_enabled{{{label}}} {}\ndcs_dataset_readiness_required{{{label}}} {}\ndcs_dataset_available{{{label}}} {}\ndcs_dataset_active_generation{{{label}}} {generation}\ndcs_dataset_behind_committed{{{label}}} {}\n", u8::from(enabled), u8::from(required), u8::from(enabled && meta.is_some()), u8::from(behind)));
        if let Some(meta) = meta {
            text.push_str(&format!(
                "dcs_dataset_snapshot_bytes{{{label}}} {}\n",
                meta.byte_length
            ));
            for (name, timestamp) in [
                ("snapshot", meta.created_unix_ms),
                ("source", meta.source_read_unix_ms),
            ] {
                if timestamp > 0 && timestamp <= now {
                    text.push_str(&format!(
                        "dcs_dataset_{name}_age_seconds{{{label}}} {}\n",
                        (now - timestamp) as f64 / 1000.
                    ));
                }
            }
        }
        if let Some(generation) = committed {
            text.push_str(&format!(
                "dcs_dataset_committed_generation{{{label}}} {generation}\n"
            ));
        }
    }
    let memory = crate::memory::sample();
    for (field, name) in [
        ("working_set_bytes", "dcs_process_working_set_bytes"),
        ("private_commit_bytes", "dcs_process_private_commit_bytes"),
        ("host_available_bytes", "dcs_host_available_bytes"),
    ] {
        if let Some(value) = memory[field].as_u64() {
            text.push_str(&format!("{name} {value}\n"));
        }
    }
    Ok(([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], text).into_response())
}

#[cfg(test)]
mod activation_tests {
    #[tokio::test]
    async fn forwarded_peer_failure_success_and_cancellation_are_observable() {
        use axum::{Router, body::Body, routing::post};
        use std::sync::{
            Arc,
            atomic::{AtomicU8, Ordering},
        };
        let mode = Arc::new(AtomicU8::new(0));
        let mut state = super::AppState::new(
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data"),
            None,
        )
        .unwrap();
        let cluster = state.current().manifest.cluster_id.clone();
        let fixture = Router::new().route(
            "/v1/lookups",
            post({
                let mode = mode.clone();
                move || {
                    let mode = mode.clone();
                    let cluster = cluster.clone();
                    async move {
                        let active = mode.load(Ordering::Relaxed);
                        let body = if active == 2 {
                            Body::from_stream(futures_util::stream::pending::<
                                Result<String, std::io::Error>,
                            >())
                        } else {
                            Body::from("{}")
                        };
                        (
                            [(
                                axum::http::header::HeaderName::from_static("x-dcs-cluster-id"),
                                if active == 0 {
                                    "wrong-cluster".to_owned()
                                } else {
                                    cluster
                                },
                            )],
                            body,
                        )
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, fixture).await.unwrap();
        });
        let runtime = Arc::get_mut(&mut state.runtime).unwrap();
        runtime.options.sql = Some(crate::sql::SqlAuthority::new(
            "invalid".into(),
            "test".into(),
            "test".into(),
            "http://127.0.0.1:1".into(),
        ));
        runtime.options.peers = vec![format!("http://{address}")];
        let headers = axum::http::HeaderMap::new();
        assert!(
            super::forward_lookup(&state, &headers, b"{}", false)
                .await
                .is_none()
        );
        mode.store(1, Ordering::Relaxed);
        assert!(
            super::forward_lookup(&state, &headers, b"{}", false)
                .await
                .is_some()
        );
        mode.store(2, Ordering::Relaxed);
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(20),
                super::forward_lookup(&state, &headers, b"{}", false)
            )
            .await
            .is_err()
        );
        assert_eq!(
            state.runtime.telemetry.peer_attempts[0].load(Ordering::Relaxed),
            3
        );
        assert_eq!(
            state.runtime.telemetry.peer_failures[0].load(Ordering::Relaxed),
            2
        );
        server.abort();
    }
    #[tokio::test]
    async fn peer_body_limits_cover_known_chunked_exact_and_stalled_responses() {
        use axum::{Router, body::Body, routing::get};
        fn chunks(count: usize) -> Body {
            Body::from_stream(futures_util::stream::iter(
                (0..count).map(|_| Ok::<_, std::io::Error>("0123456789abcdef")),
            ))
        }
        let app = Router::new()
            .route("/known", get(|| async { "x".repeat(64) }))
            .route("/chunked", get(|| async { chunks(3) }))
            .route("/exact", get(|| async { chunks(2) }))
            .route(
                "/stalled",
                get(|| async {
                    Body::from_stream(futures_util::stream::pending::<
                        Result<String, std::io::Error>,
                    >())
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_millis(200))
            .build()
            .unwrap();
        for path in ["known", "chunked"] {
            let response = client
                .get(format!("http://{address}/{path}"))
                .send()
                .await
                .unwrap();
            assert!(super::bounded_peer_body(response, 32).await.is_err());
        }
        let response = client
            .get(format!("http://{address}/exact"))
            .send()
            .await
            .unwrap();
        assert_eq!(
            super::bounded_peer_body(response, 32).await.unwrap().len(),
            32
        );
        let response = client
            .get(format!("http://{address}/stalled"))
            .send()
            .await
            .unwrap();
        assert!(super::bounded_peer_body(response, 32).await.is_err());
        server.abort();
    }
    #[test]
    fn activation_uses_the_operations_publication_not_cached_catalogue_age() {
        let state = super::AppState::new(
            std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data"),
            None,
        )
        .unwrap();
        let mut pending =
            serde_json::json!({"state":"committed","dataset_id":1,"activation_generation":2});
        super::mark_activation(&state.current(), &mut pending);
        assert_eq!(pending["state"], "committed-not-active");
        let mut visible =
            serde_json::json!({"state":"committed","dataset_id":1,"activation_generation":1});
        super::mark_activation(&state.current(), &mut visible);
        assert_eq!(visible["state"], "active");
    }
}
