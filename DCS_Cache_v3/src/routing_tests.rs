use crate::{
    api::{AppState, router},
    store::{BuildSelection, SourceData, Store},
};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
    response::IntoResponse,
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tower::ServiceExt;

fn fixtures() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data")
}
struct Peer {
    state: AppState,
    url: String,
    delay: Arc<AtomicU64>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn peer(cluster: &str, dataset: u32, generation: u64) -> Peer {
    let state = AppState::new(fixtures(), None).unwrap();
    let base = Store::build(
        SourceData::load(&fixtures()).unwrap(),
        state.runtime.root(),
        1,
        1,
        cluster.to_owned(),
    )
    .unwrap();
    // Establish this owned peer fixture's explicit cluster before deriving a
    // previous generation; never retain the constructor's unrelated identity.
    base.persist_with_previous(state.runtime.root(), None)
        .unwrap();
    let store = Store::build_selected(
        SourceData::load(&fixtures()).unwrap(),
        state.runtime.root(),
        generation,
        1,
        cluster.to_owned(),
        Some(&base),
        BuildSelection {
            dataset: Some(dataset),
            ..Default::default()
        },
    )
    .unwrap();
    store.persist(state.runtime.root()).unwrap();
    *state.runtime.local_head.write().unwrap() = Some(store.manifest.clone());
    *state.store.write().unwrap() = Arc::new(store);
    let delay = Arc::new(AtomicU64::new(0));
    let app = router(state.clone()).layer(axum::middleware::from_fn({
        let delay = delay.clone();
        move |request: axum::extract::Request, next: axum::middleware::Next| {
            let delay = delay.clone();
            async move {
                if request.uri().path() == "/v1/lookups" {
                    let pause = delay.load(Ordering::Relaxed);
                    if pause == u64::MAX {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    tokio::time::sleep(Duration::from_millis(pause)).await;
                }
                next.run(request).await
            }
        }
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    Peer {
        state,
        url,
        delay,
        task,
    }
}
fn packet() -> Value {
    json!({"operations":[
    {"operation":"payment_frequency_exists","account_number":10000000001_i64},
    {"operation":"wealth_clients_exists","account_number":10000000001_i64}
],"min_preferred_generations":{"1":3,"3":4}})
}
async fn query(app: axum::Router, hop: bool) -> Value {
    let mut request = Request::builder()
        .method("POST")
        .uri("/v1/lookups")
        .header("content-type", "application/json");
    if hop {
        request = request.header("x-dcs-read-hop", "1");
    }
    let response = app
        .oneshot(request.body(Body::from(packet().to_string())).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&to_bytes(response.into_body(), 100000).await.unwrap()).unwrap()
}
fn binary() -> Vec<u8> {
    let mut bytes = b"DCL3".to_vec();
    bytes.extend([3, 0, 0, 0]);
    bytes.extend([0; 16]);
    bytes.extend(2u32.to_le_bytes());
    for (id, dataset, preferred) in [(7u32, 3u32, 4i64), (9, 1, 3)] {
        bytes.extend(36u32.to_le_bytes());
        bytes.extend(id.to_le_bytes());
        bytes.extend(dataset.to_le_bytes());
        bytes.extend(1u32.to_le_bytes());
        bytes.extend([1, 0, 0, 0]);
        bytes.extend(preferred.to_le_bytes());
        bytes.extend(8u32.to_le_bytes());
        bytes.extend(10000000001i64.to_le_bytes());
    }
    bytes
}

#[tokio::test]
async fn different_peers_resolve_dataset_groups_for_json_and_binary_without_forwarding_loops() {
    let mut parent = AppState::new(fixtures(), None).unwrap();
    let cluster = parent.current().manifest.cluster_id.clone();
    let wealth = peer(&cluster, 1, 3).await;
    let payment = peer(&cluster, 3, 4).await;
    let runtime = Arc::get_mut(&mut parent.runtime).unwrap();
    runtime.options.peers = vec![wealth.url.clone(), payment.url.clone()];
    runtime.options.policy.peer_read_timeout_ms = 500;
    parent.runtime.refresh_peer_availability().await;
    let app = router(parent.clone());
    let answer = query(app.clone(), false).await;
    assert_eq!(answer["results"][0]["generation"], 4);
    assert_eq!(answer["results"][1]["generation"], 3);
    assert_eq!(answer["results"][0]["stale"], false);
    assert_eq!(parent.runtime.requests.load(Ordering::Relaxed), 1);
    assert_eq!(wealth.state.runtime.lookups.load(Ordering::Relaxed), 1);
    assert_eq!(payment.state.runtime.lookups.load(Ordering::Relaxed), 1);
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/lookups")
                .header("content-type", "application/vnd.dcs.lookup")
                .body(Body::from(binary()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let response = to_bytes(response.into_body(), 10000).await.unwrap();
    assert_eq!(u32::from_le_bytes(response[32..36].try_into().unwrap()), 7);
    assert_eq!(i64::from_le_bytes(response[44..52].try_into().unwrap()), 4);
    assert_eq!(u32::from_le_bytes(response[64..68].try_into().unwrap()), 9);
    assert_eq!(i64::from_le_bytes(response[76..84].try_into().unwrap()), 3);
    let before = (
        wealth.state.runtime.requests.load(Ordering::Relaxed),
        payment.state.runtime.requests.load(Ordering::Relaxed),
    );
    let answer = query(app, true).await;
    assert_eq!(answer["results"][0]["generation"], 1);
    assert_eq!(answer["results"][0]["stale"], true);
    assert_eq!(
        before,
        (
            wealth.state.runtime.requests.load(Ordering::Relaxed),
            payment.state.runtime.requests.load(Ordering::Relaxed)
        )
    );
}

#[tokio::test]
async fn failed_and_slow_groups_do_not_discard_another_peers_success() {
    let mut parent = AppState::new(fixtures(), None).unwrap();
    let cluster = parent.current().manifest.cluster_id.clone();
    let wealth = peer(&cluster, 1, 3).await;
    let payment = peer(&cluster, 3, 4).await;
    let runtime = Arc::get_mut(&mut parent.runtime).unwrap();
    runtime.options.peers = vec![wealth.url.clone(), payment.url.clone()];
    runtime.options.policy.peer_read_timeout_ms = 300;
    parent.runtime.refresh_peer_availability().await;
    let app = router(parent.clone());
    wealth.delay.store(u64::MAX, Ordering::Relaxed);
    payment.delay.store(50, Ordering::Relaxed);
    let answer = query(app.clone(), false).await;
    assert_eq!(answer["results"][0]["generation"], 4);
    assert_eq!(answer["results"][1]["generation"], 1);
    assert_eq!(answer["results"][1]["stale"], true);
    parent
        .runtime
        .peer_directory
        .observe(&wealth.url, [(1, 3)].into_iter().collect());
    wealth.delay.store(1000, Ordering::Relaxed);
    payment.delay.store(0, Ordering::Relaxed);
    let start = std::time::Instant::now();
    let answer = query(app, false).await;
    assert!(start.elapsed() < Duration::from_millis(800));
    assert_eq!(answer["results"][0]["generation"], 4);
    assert_eq!(answer["results"][1]["generation"], 1);
    assert_eq!(answer["results"][1]["stale"], true);
}

#[tokio::test]
async fn foreign_peer_catalogue_is_not_authority_and_cannot_supply_absence() {
    let mut parent = AppState::new(fixtures(), None).unwrap();
    let foreign = peer("another-cluster", 1, 9).await;
    Arc::get_mut(&mut parent.runtime).unwrap().options.peers = vec![foreign.url.clone()];
    let before = *parent.runtime.local_verified.read().unwrap();
    parent.runtime.refresh_peer_availability().await;
    assert_eq!(*parent.runtime.local_verified.read().unwrap(), before);
    let hints = parent.runtime.peer_directory.availability(
        &parent.runtime.peer_urls(),
        Duration::from_secs(15),
        Duration::from_secs(2),
        |_| true,
    );
    assert!(hints[0]["datasets"].as_array().unwrap().is_empty());
    assert_eq!(hints[0]["recent_failure"], true);
    let answer = query(router(parent), false).await;
    assert_eq!(answer["results"][0]["generation"], 1);
    assert_eq!(answer["results"][0]["stale"], true);
    assert_eq!(foreign.state.runtime.requests.load(Ordering::Relaxed), 0);
}
