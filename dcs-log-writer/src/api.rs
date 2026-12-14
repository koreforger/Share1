use crate::{
    config::{has_fixed, persist, Document, Mapping, Runtime},
    mapping::CompiledMapping,
    pipeline::{publish, WriterCommand},
    state::State,
};
use axum::{
    extract::{DefaultBodyLimit, Path, Query, Request, State as Extract},
    http::{header, HeaderMap, StatusCode},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    sync::{atomic::Ordering, Arc},
    time::Duration,
};
use tokio::sync::oneshot;

#[derive(Debug)]
pub struct ApiError(StatusCode, String);
type ApiResult<T> = Result<T, ApiError>;
impl<E: Into<anyhow::Error>> From<E> for ApiError {
    fn from(e: E) -> Self {
        Self(StatusCode::UNPROCESSABLE_ENTITY, format!("{:#}", e.into()))
    }
}
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({"error":self.1,"status":self.0.as_u16()})),
        )
            .into_response()
    }
}
fn unavailable(msg: &str) -> ApiError {
    ApiError(StatusCode::SERVICE_UNAVAILABLE, msg.into())
}
pub fn router(state: Arc<State>) -> Router {
    let api = Router::new()
        .route("/capabilities", get(capabilities))
        .route("/state", get(snapshot))
        .route("/status", get(snapshot))
        .route("/config", get(config).put(replace_config))
        .route("/config/validate", post(validate_config))
        .route("/runtime", get(runtime).put(save_runtime))
        .route("/mappings", get(mappings).post(create_mapping))
        .route(
            "/mappings/{id}",
            get(mapping).put(save_mapping).delete(delete_mapping),
        )
        .route("/mappings/validate", post(validate_mapping))
        .route("/dry-run", post(dry_run))
        .route("/samples/{kind}", get(sample))
        .route("/publish", post(publish_messages))
        .route("/actions/flush", post(flush))
        .route("/actions/reserve-keys", post(reserve))
        .route("/actions/reload", post(reload))
        .route("/actions/restart", post(restart))
        .route("/events", get(events))
        .route("/deadletters", get(deadletters))
        .route("/deadletters/{id}/retry", post(retry_deadletter))
        .route("/metrics", get(metrics))
        .route_layer(middleware::from_fn_with_state(state.clone(), authorize));
    Router::new()
        .nest("/api/v1", api)
        .route(
            "/",
            get(|| async { Html(include_str!("../web/index.html")) }),
        )
        .route(
            "/app.js",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/javascript; charset=utf-8")],
                    include_str!("../web/app.js"),
                )
            }),
        )
        .route(
            "/styles.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("../web/styles.css"),
                )
            }),
        )
        .route(
            "/health/live",
            get(|| async { Json(json!({"status":"alive","version":env!("CARGO_PKG_VERSION")})) }),
        )
        .route("/health/ready", get(ready))
        .route("/health", get(ready))
        .route("/openapi.json", get(openapi))
        .route("/api/schema", get(schema))
        .fallback(|| async {
            (
                StatusCode::NOT_FOUND,
                Json(json!({"error":"route not found"})),
            )
        })
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
        .layer(middleware::from_fn(security_headers))
        .with_state(state)
}
async fn security_headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let h = response.headers_mut();
    h.insert("x-content-type-options", "nosniff".parse().unwrap());
    h.insert("x-frame-options", "DENY".parse().unwrap());
    h.insert("referrer-policy", "no-referrer".parse().unwrap());
    h.insert("cache-control", "no-store".parse().unwrap());
    h.insert("content-security-policy","default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'".parse().unwrap());
    response
}
async fn authorize(Extract(state): Extract<Arc<State>>, request: Request, next: Next) -> Response {
    if let Some(expected) = &state.token {
        let actual = request
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        // Compare every byte for equal-length tokens, rather than returning on the first mismatched byte.
        if actual.len() != expected.len()
            || actual
                .bytes()
                .zip(expected.bytes())
                .fold(0u8, |acc, (a, b)| acc | (a ^ b))
                != 0
        {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({"error":"valid Bearer token required"})),
            )
                .into_response();
        }
    } else {
        let host = request
            .headers()
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        if !(host.starts_with("localhost:")
            || host.starts_with("127.0.0.1:")
            || host.starts_with("[::1]:")
            || ["localhost", "127.0.0.1", "[::1]"].contains(&host))
        {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({"error":"loopback Host required without API_TOKEN"})),
            )
                .into_response();
        }
    }
    if !matches!(
        *request.method(),
        axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
    ) {
        if let Some(origin) = request
            .headers()
            .get(header::ORIGIN)
            .and_then(|v| v.to_str().ok())
        {
            let host = request
                .headers()
                .get(header::HOST)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            if origin != format!("http://{host}") && origin != format!("https://{host}") {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({"error":"cross-origin mutations rejected"})),
                )
                    .into_response();
            }
        }
    }
    next.run(request).await
}
async fn ready(Extract(state): Extract<Arc<State>>) -> Response {
    let ready = state.ready();
    (if ready{StatusCode::OK}else{StatusCode::SERVICE_UNAVAILABLE},Json(json!({"status":if ready{"ready"}else{"not_ready"},"running":state.running.load(Ordering::Relaxed),"sql":state.sql_ready.load(Ordering::Relaxed),"draining":state.draining.load(Ordering::Relaxed),"consumers":state.details.lock().unwrap().consumers}))).into_response()
}
async fn snapshot(Extract(state): Extract<Arc<State>>) -> Json<Value> {
    Json(state.snapshot().await)
}
async fn config(Extract(state): Extract<Arc<State>>) -> Response {
    let doc = state.saved.lock().await;
    let mut response = Json(doc.clone()).into_response();
    response.headers_mut().insert(
        header::ETAG,
        format!("\"{}\"", doc.revision).parse().unwrap(),
    );
    response
}
fn check_revision(headers: &HeaderMap, revision: u64) -> ApiResult<()> {
    let value = headers
        .get(header::IF_MATCH)
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| {
            ApiError(
                StatusCode::PRECONDITION_REQUIRED,
                "If-Match: \"<revision>\" is required".into(),
            )
        })?;
    if value != format!("\"{revision}\"") {
        return Err(ApiError(
            StatusCode::PRECONDITION_FAILED,
            "configuration changed; refresh before saving".into(),
        ));
    }
    Ok(())
}
async fn save(
    state: &State,
    headers: &HeaderMap,
    change: impl FnOnce(&mut Document) -> ApiResult<()>,
) -> ApiResult<Json<Value>> {
    if state.restarting.load(Ordering::SeqCst) {
        return Err(ApiError(StatusCode::CONFLICT, "restart in progress".into()));
    }
    let mut saved = state.saved.lock().await;
    check_revision(headers, saved.revision)?;
    let mut next = saved.clone();
    change(&mut next)?;
    next.revision = saved
        .revision
        .checked_add(1)
        .ok_or_else(|| unavailable("revision exhausted"))?;
    persist(&state.path, &next)?;
    *saved = next.clone();
    state.event(
        "CONFIG",
        "INFO",
        format!(
            "Configuration revision {} saved atomically; not active until reload/restart",
            next.revision
        ),
    );
    Ok(Json(
        json!({"revision":next.revision,"activeRevision":state.config().document.revision,"staged":true,"restartRequired":next.runtime!=state.config().document.runtime}),
    ))
}
async fn replace_config(
    Extract(s): Extract<Arc<State>>,
    headers: HeaderMap,
    Json(doc): Json<Document>,
) -> ApiResult<Json<Value>> {
    save(&s, &headers, |d| {
        *d = doc;
        Ok(())
    })
    .await
}
async fn validate_config(Json(doc): Json<Document>) -> ApiResult<Json<Value>> {
    doc.compile()?;
    Ok(Json(json!({"valid":true})))
}
async fn runtime(Extract(s): Extract<Arc<State>>) -> Json<Value> {
    let saved = s.saved.lock().await;
    Json(
        json!({"saved":saved.runtime,"active":s.config().document.runtime,"revision":saved.revision}),
    )
}
async fn save_runtime(
    Extract(s): Extract<Arc<State>>,
    headers: HeaderMap,
    Json(runtime): Json<Runtime>,
) -> ApiResult<Json<Value>> {
    save(&s, &headers, |d| {
        d.runtime = runtime;
        Ok(())
    })
    .await
}
fn mapping_view(m: &Mapping) -> Value {
    let mut v = serde_json::to_value(m).unwrap();
    v["hasFixedStruct"] = json!(has_fixed(&m.kind));
    v
}
async fn mappings(Extract(s): Extract<Arc<State>>) -> Json<Value> {
    let saved = s.saved.lock().await;
    Json(
        json!({"revision":saved.revision,"items":saved.mappings.iter().map(mapping_view).collect::<Vec<_>>()}),
    )
}
async fn mapping(
    Extract(s): Extract<Arc<State>>,
    Path(id): Path<String>,
) -> ApiResult<Json<Value>> {
    let d = s.saved.lock().await;
    let m = d
        .mappings
        .iter()
        .find(|m| m.id == id)
        .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "mapping not found".into()))?;
    Ok(Json(mapping_view(m)))
}
async fn create_mapping(
    Extract(s): Extract<Arc<State>>,
    headers: HeaderMap,
    Json(mapping): Json<Mapping>,
) -> ApiResult<Json<Value>> {
    save(&s, &headers, |d| {
        if d.mappings.iter().any(|m| m.id == mapping.id) {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "mapping already exists".into(),
            ));
        }
        d.mappings.push(mapping);
        Ok(())
    })
    .await
}
async fn save_mapping(
    Extract(s): Extract<Arc<State>>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(mapping): Json<Mapping>,
) -> ApiResult<Json<Value>> {
    save(&s, &headers, |d| {
        if id != mapping.id {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "path and mapping id differ".into(),
            ));
        }
        let m = d
            .mappings
            .iter_mut()
            .find(|m| m.id == id)
            .ok_or_else(|| ApiError(StatusCode::NOT_FOUND, "mapping not found".into()))?;
        *m = mapping;
        Ok(())
    })
    .await
}
async fn delete_mapping(
    Extract(s): Extract<Arc<State>>,
    Path(id): Path<String>,
    headers: HeaderMap,
) -> ApiResult<Json<Value>> {
    save(&s, &headers, |d| {
        let before = d.mappings.len();
        d.mappings.retain(|m| m.id != id);
        if before == d.mappings.len() {
            return Err(ApiError(StatusCode::NOT_FOUND, "mapping not found".into()));
        }
        Ok(())
    })
    .await
}
async fn validate_mapping(
    Extract(s): Extract<Arc<State>>,
    Json(m): Json<Mapping>,
) -> ApiResult<Json<Value>> {
    let mut d = s.saved.lock().await.clone();
    d.mappings.retain(|v| v.id != m.id);
    d.mappings.push(m);
    d.compile()?;
    Ok(Json(json!({"valid":true})))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DryRun {
    mapping: Mapping,
    payload: Value,
}
async fn dry_run(
    Extract(s): Extract<Arc<State>>,
    Json(body): Json<DryRun>,
) -> ApiResult<Json<Value>> {
    let mut d = s.saved.lock().await.clone();
    d.mappings
        .retain(|m| m.id != body.mapping.id && m.kind != body.mapping.kind);
    d.mappings.push(body.mapping.clone());
    d.compile()?;
    let compiled = CompiledMapping::new(body.mapping)?;
    if body.payload.get("type").and_then(Value::as_str) != Some(compiled.mapping.kind.as_str()) {
        return Err(ApiError(
            StatusCode::UNPROCESSABLE_ENTITY,
            "payload type does not match mapping".into(),
        ));
    }
    if compiled.ignored(&body.payload)? {
        return Ok(Json(
            json!({"ignored":true,"reason":"DoNotStore=true","keyCount":0,"entities":[],"previewOnly":true}),
        ));
    }
    let mut prepared = compiled.prepare(&body.payload, d.runtime.max_batch_rows)?;
    let keys: Vec<_> = (1..=prepared.key_count as i64).collect();
    prepared.assign(&keys)?;
    Ok(Json(
        json!({"ignored":false,"mode":compiled.mapping.mode,"keyCount":prepared.key_count,"entities":prepared.entities,"previewOnly":true,"keyNotice":"Synthetic preview IDs only; no keys reserved, SQL written, or offsets changed"}),
    ))
}
#[derive(Deserialize)]
struct SampleQuery {
    #[serde(default)]
    ignored: bool,
}
async fn sample(Path(kind): Path<String>, Query(query): Query<SampleQuery>) -> Json<Value> {
    Json(crate::mapping::sample(&kind, query.ignored))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publish {
    messages: Vec<Value>,
}
async fn publish_messages(
    Extract(s): Extract<Arc<State>>,
    Json(body): Json<Publish>,
) -> ApiResult<Json<Value>> {
    let runtime = s.config().document.runtime.clone();
    let results = publish(&runtime, body.messages).await?;
    Ok(Json(json!({"deliveries":results})))
}
async fn flush(Extract(s): Extract<Arc<State>>) -> ApiResult<Json<Value>> {
    let tx = s
        .writer
        .read()
        .await
        .clone()
        .ok_or_else(|| unavailable("writer is not running"))?;
    let (reply, rx) = oneshot::channel();
    tx.send(WriterCommand::Flush(reply)).await?;
    tokio::time::timeout(Duration::from_secs(30), rx)
        .await??
        .map_err(anyhow::Error::msg)?;
    Ok(Json(json!({"flushed":true})))
}
async fn reserve(Extract(s): Extract<Arc<State>>) -> ApiResult<Json<Value>> {
    let keys = s
        .keys
        .read()
        .await
        .clone()
        .ok_or_else(|| unavailable("key dispenser is not running"))?;
    tokio::time::timeout(Duration::from_secs(15), keys.reserve()).await??;
    Ok(Json(json!({"reserved":true})))
}
async fn reload(Extract(s): Extract<Arc<State>>, headers: HeaderMap) -> ApiResult<Json<Value>> {
    if s.restarting.load(Ordering::SeqCst) {
        return Err(ApiError(StatusCode::CONFLICT, "restart in progress".into()));
    }
    let saved = s.saved.lock().await;
    check_revision(&headers, saved.revision)?;
    if saved.runtime != s.config().document.runtime {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "runtime settings changed; pipeline restart required".into(),
        ));
    }
    *s.active.write().unwrap() = Arc::new(saved.compile()?);
    s.event(
        "CONFIG",
        "INFO",
        format!(
            "Mapping revision {} activated; in-flight messages retain their compiled snapshot",
            saved.revision
        ),
    );
    Ok(Json(
        json!({"activeRevision":saved.revision,"reloaded":true}),
    ))
}
async fn restart(Extract(s): Extract<Arc<State>>, headers: HeaderMap) -> ApiResult<Response> {
    {
        let saved = s.saved.lock().await;
        check_revision(&headers, saved.revision)?;
    }
    if s.restarting.swap(true, Ordering::SeqCst) {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "restart already in progress".into(),
        ));
    }
    let (tx, _rx) = oneshot::channel();
    if s.restart.send(tx).await.is_err() {
        s.restarting.store(false, Ordering::SeqCst);
        return Err(unavailable("supervisor stopped"));
    }
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({"accepted":true,"status":"draining","poll":"/api/v1/state"})),
    )
        .into_response())
}
#[derive(Deserialize)]
struct EventQuery {
    #[serde(default)]
    after: u64,
    #[serde(default)]
    category: Option<String>,
}
async fn events(Extract(s): Extract<Arc<State>>, Query(q): Query<EventQuery>) -> Json<Value> {
    let d = s.details.lock().unwrap();
    Json(
        json!({"cursor":d.events_sequence,"items":d.logs.iter().filter(|e|e.seq>q.after&&q.category.as_ref().is_none_or(|cat|cat==&e.cat)).collect::<Vec<_>>()}),
    )
}
async fn deadletters(Extract(s): Extract<Arc<State>>) -> Json<Value> {
    Json(
        json!({"items":s.dead_letters.lock().unwrap().iter().rev().collect::<Vec<_>>(),"retainedInApi":200,"storage":"size-rotated DATA_DIR/deadletters.active.jsonl; external jobs may move/delete deadletters.closed.*.jsonl"}),
    )
}
async fn retry_deadletter(
    Extract(s): Extract<Arc<State>>,
    Path(id): Path<u64>,
) -> ApiResult<Json<Value>> {
    let payload = s
        .dead_letters
        .lock()
        .unwrap()
        .iter()
        .find(|d| d.id == id)
        .map(|d| d.payload.clone())
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                "dead letter not found in retained window".into(),
            )
        })?;
    let value: Value = serde_json::from_slice(&payload)?;
    let results = publish(&s.config().document.runtime, vec![value]).await?;
    s.event(
        "DLQ",
        "INFO",
        format!("Dead letter {id} republished; original retained"),
    );
    Ok(Json(json!({"deliveries":results})))
}
async fn metrics(Extract(s): Extract<Arc<State>>) -> Response {
    (
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4")],
        s.prometheus(),
    )
        .into_response()
}
async fn schema() -> Json<Value> {
    Json(serde_json::to_value(schemars::schema_for!(Document)).unwrap())
}
async fn capabilities() -> Json<Value> {
    let features = rdkafka::ClientConfig::new()
        .create_native_config()
        .and_then(|c| c.get("builtin.features"))
        .unwrap_or_default();
    Json(
        json!({"fixedTypes":["demo.transaction.v1","CardTransaction.v2"],"kafkaFeatures":features,"writerConnections":1,"sqlTransport":"native TDS TVP parameters -> stored procedures","previewKeys":"synthetic only","pathSyntax":["$","$.field","[index]","[*]"],"types":["bigint","int","bit","nvarchar(n|max)","varchar(n|max)","decimal(p,s)","numeric(p,s)","date","datetime2","datetimeoffset"]}),
    )
}
async fn openapi() -> Json<Value> {
    let mut spec: Value = serde_json::from_str(include_str!("../web/openapi.json")).unwrap();
    let mut document = serde_json::to_value(schemars::schema_for!(Document)).unwrap();
    if let Some(defs) = document.as_object_mut().unwrap().remove("$defs") {
        for (name, definition) in defs.as_object().unwrap() {
            spec["components"]["schemas"][name] = definition.clone();
        }
    }
    document.as_object_mut().unwrap().remove("$schema");
    spec["components"]["schemas"]["Document"] = document;
    rewrite_refs(&mut spec);
    Json(spec)
}
fn rewrite_refs(value: &mut Value) {
    match value {
        Value::Object(map) => {
            if let Some(Value::String(reference)) = map.get_mut("$ref") {
                *reference = reference.replace("#/$defs/", "#/components/schemas/");
            }
            for child in map.values_mut() {
                rewrite_refs(child);
            }
        }
        Value::Array(array) => {
            for child in array {
                rewrite_refs(child);
            }
        }
        _ => {}
    }
}
