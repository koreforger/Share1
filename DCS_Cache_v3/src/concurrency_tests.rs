use super::*;
use crate::policy::{DatasetRuntimePolicy, ResourceClassPolicy};

async fn fixture(sql: Option<Arc<SqlAuthority>>) -> AppState {
    let data = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data");
    let base = AppState::new(data.clone(), None).unwrap();
    let temp = tempfile::tempdir().unwrap();
    let mut options = base.runtime.options.clone();
    options.snapshot_root = temp.path().to_owned();
    options.sql = sql;
    options.max_build_memory_bytes = 8 * 1024 * 1024;
    options.policy.max_concurrent_builds = 2;
    options.policy.resource_classes.insert(
        "small".into(),
        ResourceClassPolicy {
            max_build_memory_bytes: 2 * 1024 * 1024,
            max_concurrent_builds: 2,
        },
    );
    for id in [1, 3] {
        options.policy.dataset_overrides.insert(
            id,
            DatasetRuntimePolicy {
                resource_class: Some("small".into()),
                ..Default::default()
            },
        );
    }
    let runtime = Runtime::open(options, Some(temp)).unwrap();
    AppState::configured(data, None, runtime).await.unwrap()
}
fn pause(state: &AppState) -> (Arc<tokio::sync::Semaphore>, Arc<tokio::sync::Semaphore>) {
    let entered = Arc::new(tokio::sync::Semaphore::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    *state.runtime.test_pause.lock().unwrap() = Some((1, entered.clone(), release.clone()));
    (entered, release)
}
async fn entered(signal: &tokio::sync::Semaphore) {
    tokio::time::timeout(Duration::from_secs(10), signal.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}

#[tokio::test]
async fn opposite_completion_preserves_siblings_durable_head_and_pinned_readers() {
    let state = fixture(None).await;
    let old = state.current();
    let (signal, release) = pause(&state);
    let first = tokio::spawn({
        let state = state.clone();
        async move { state.rebuild(Some(1)).await }
    });
    entered(&signal).await;
    assert!(state.rebuild(Some(1)).await.is_err());
    assert!(state.rebuild(None).await.is_err());
    let orphan = state.runtime.root().join("1-unpublished.snapshot");
    fs::write(&orphan, b"staged").unwrap();
    state.runtime.cleanup(&state.current());
    assert!(orphan.exists());
    let second = state.rebuild(Some(3)).await.unwrap();
    assert!(!first.is_finished());
    assert_eq!(
        state.current().snapshot(1).unwrap().meta,
        old.snapshot(1).unwrap().meta
    );
    release.add_permits(1);
    let first = first.await.unwrap().unwrap();
    assert!(first < second);
    assert_eq!(state.current().snapshot(1).unwrap().meta.generation, first);
    assert_eq!(state.current().snapshot(3).unwrap().meta.generation, second);
    let recovered = Store::recover(state.runtime.root()).unwrap();
    assert_eq!(
        recovered.manifest.snapshots,
        state.current().manifest.snapshots
    );
    assert!(old.snapshot(1).unwrap().meta.generation < first);
    assert!(old.snapshot(3).unwrap().meta.generation < second);
    state
        .runtime
        .catch_up_available(old.manifest.clone(), Some(&old))
        .await
        .unwrap();
    assert_eq!(
        state.current().manifest.snapshots,
        recovered.manifest.snapshots,
        "late catch-up cannot reinstall old siblings"
    );
    let status = state.runtime.build_diagnostics();
    assert_eq!(status["admission"]["active_builds"], 0);
    assert_eq!(status["datasets"]["1"]["generation"], first);
    assert_eq!(status["datasets"]["3"]["generation"], second);
}

#[tokio::test]
async fn cancelled_build_releases_admission_without_activating_or_reusing_generation() {
    let state = fixture(None).await;
    let old = state.current();
    let (signal, release) = pause(&state);
    let task = tokio::spawn({
        let state = state.clone();
        async move { state.rebuild(Some(1)).await }
    });
    entered(&signal).await;
    task.abort();
    let _ = task.await;
    assert_eq!(state.runtime.build_scheduler.usage(), (0, 0));
    assert_eq!(state.current().manifest.snapshots, old.manifest.snapshots);
    *state.runtime.test_pause.lock().unwrap() = None;
    release.add_permits(1);
    let next = state.rebuild(Some(1)).await.unwrap();
    assert!(
        next >= old.generation + 2,
        "cancelled reservations leave holes"
    );
}

#[tokio::test]
async fn independent_durable_file_intents_run_concurrently_and_finish_their_own_generation() {
    let state = fixture(None).await;
    let (signal, release) = pause(&state);
    let one = state.local_intent("test", "one", 1, "reload").unwrap();
    let three = state.local_intent("test", "three", 3, "reload").unwrap();
    state.start_workers();
    entered(&signal).await;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let operations = state.local_operations().unwrap();
            if operations
                .iter()
                .any(|o| o["operation_id"] == three["operation_id"] && o["state"] == "active")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let operations = state.local_operations().unwrap();
    assert_eq!(
        operations
            .iter()
            .find(|o| o["operation_id"] == one["operation_id"])
            .unwrap()["state"],
        "building"
    );
    release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let operations = state.local_operations().unwrap();
            if operations.iter().all(|o| o["state"] == "active") {
                for operation in operations {
                    let id = operation["dataset_id"].as_u64().unwrap() as u32;
                    assert_eq!(
                        operation["generation"],
                        state.current().snapshot(id).unwrap().meta.generation
                    );
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn concurrent_reset_reload_retries_coalesce_without_losing_newer_intent_or_scope() {
    let state = fixture(None).await;
    let mut submissions = Vec::new();
    for request in 0..64 {
        let state = state.clone();
        submissions.push(tokio::task::spawn_blocking(move || {
            let group = request % 16;
            state
                .local_intent(
                    "stampede",
                    &format!("key-{group}"),
                    if group % 2 == 0 { 1 } else { 3 },
                    if group % 4 == 0 { "reset" } else { "reload" },
                )
                .unwrap()
        }));
    }
    let mut ids = std::collections::BTreeSet::new();
    for submission in submissions {
        ids.insert(
            submission.await.unwrap()["operation_id"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    assert_eq!(ids.len(), 16);
    assert!(
        state
            .local_intent("stampede", "key-0", 3, "reload")
            .is_err()
    );
    let separate = state
        .local_intent("another-caller", "key-0", 1, "reset")
        .unwrap();
    assert!(!ids.contains(separate["operation_id"].as_str().unwrap()));
    let (signal, release) = pause(&state);
    state.start_workers();
    entered(&signal).await;
    *state.runtime.test_pause.lock().unwrap() = None;
    let late = state
        .local_intent("stampede", "after-capture", 1, "reload")
        .unwrap();
    assert_eq!(late["state"], "pending");
    release.add_permits(1);
    let completed = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let operations = state.local_operations().unwrap();
            if operations.len() == 18 && operations.iter().all(|o| o["state"] == "active") {
                break operations;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let late_generation = completed
        .iter()
        .find(|o| o["operation_id"] == late["operation_id"])
        .unwrap()["generation"]
        .as_u64()
        .unwrap();
    for operation in completed
        .iter()
        .filter(|o| o["dataset_id"] == 1 && o["operation_id"] != late["operation_id"])
    {
        assert!(operation["generation"].as_u64().unwrap() < late_generation);
    }
    assert_eq!(
        state.current().snapshot(1).unwrap().meta.generation,
        late_generation
    );
    assert_eq!(
        Store::recover(state.runtime.root())
            .unwrap()
            .manifest
            .snapshots,
        state.current().manifest.snapshots
    );
}

#[tokio::test]
#[ignore = "requires isolated restricted SQL fixture"]
async fn committed_sql_survives_manifest_activation_failure_and_reconciles_publication_journal() {
    let sql = SqlAuthority::new(
        std::env::var("DCS_TEST_SQL").unwrap(),
        format!("activation-fault-{}", uuid::Uuid::new_v4()),
        "fault".into(),
        "http://127.0.0.1:19998".into(),
    );
    let state = fixture(Some(sql.clone())).await;
    let old = state.current();
    let operation = sql
        .apply(
            "fault",
            "committed-before-activation",
            1,
            "reload",
            &json!({}),
        )
        .await
        .unwrap();
    let operation_id = uuid::Uuid::parse_str(operation["operation_id"].as_str().unwrap()).unwrap();
    let (signal, release) = pause(&state);
    let work = tokio::spawn({
        let state = state.clone();
        async move { state.rebuild(Some(1)).await }
    });
    entered(&signal).await;
    *state.runtime.test_pause.lock().unwrap() = None;
    let active = state.runtime.root().join("active.json");
    fs::remove_file(&active).unwrap();
    fs::create_dir(&active).unwrap();
    release.add_permits(1);
    assert!(work.await.unwrap().is_err());
    assert_eq!(
        state.current().manifest.snapshots,
        old.manifest.snapshots,
        "Unpersisted candidate became visible"
    );
    sql.lease().await.unwrap();
    let committed = sql.latest.read().unwrap().clone().unwrap();
    let new = committed
        .snapshots
        .iter()
        .find(|m| m.dataset_id == 1)
        .unwrap();
    assert!(new.generation > old.snapshot(1).unwrap().meta.generation);
    assert_eq!(
        sql.operation(operation_id, "fault", false).await.unwrap()["state"],
        "committed"
    );
    let pending = state.runtime.pending_publications().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].snapshots[0].generation, new.generation);
    state.runtime.cleanup(&state.current());
    assert!(
        state.runtime.root().join(&new.file).exists(),
        "Unknown publication was deleted"
    );
    fs::remove_dir(active).unwrap();
    state
        .runtime
        .catch_up_available(committed.clone(), Some(&old))
        .await
        .unwrap();
    assert_eq!(state.current().manifest.snapshots, committed.snapshots);
    assert_eq!(
        Store::recover(state.runtime.root())
            .unwrap()
            .manifest
            .snapshots,
        committed.snapshots
    );
    state.runtime.retention_cycle().await.unwrap();
    assert!(state.runtime.pending_publications().unwrap().is_empty());
    assert!(sql.reserve().await.unwrap().0 > new.generation);
}

#[tokio::test]
#[ignore = "requires isolated restricted SQL fixture and administrative observer"]
async fn lost_sql_publication_response_keeps_intent_and_recovers_committed_generation() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_util::compat::TokioAsyncWriteCompatExt;
    let hold = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let bridge = tokio::spawn({
        let hold = hold.clone();
        async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted=listener.accept()=>{
                        let (inbound,_)=accepted.unwrap();let hold=hold.clone();
                        connections.spawn(async move {
                            let Ok(outbound)=tokio::net::TcpStream::connect("127.0.0.1:11433").await else{return;};
                            let (mut client_read,mut client_write)=inbound.into_split();let (mut sql_read,mut sql_write)=outbound.into_split();
                            let upstream=tokio::io::copy(&mut client_read,&mut sql_write);
                            let downstream=async {
                                let mut bytes=[0_u8;16384];
                                loop {let n=sql_read.read(&mut bytes).await?;if n==0{break;}
                                    while hold.load(Ordering::Acquire){tokio::time::sleep(Duration::from_millis(5)).await;}
                                    client_write.write_all(&bytes[..n]).await?;
                                } Ok::<_,std::io::Error>(())
                            };
                            tokio::select!{_=upstream=>{},_=downstream=>{}}
                        });
                    }
                    _=connections.join_next(),if !connections.is_empty()=>{}
                }
            }
        }
    });
    async fn admin() -> tiberius::Client<tokio_util::compat::Compat<tokio::net::TcpStream>> {
        let config =
            tiberius::Config::from_ado_string(&std::env::var("DCS_TEST_SQL_ADMIN").unwrap())
                .unwrap();
        let tcp = tokio::net::TcpStream::connect(config.get_addr())
            .await
            .unwrap();
        tiberius::Client::connect(config, tcp.compat_write())
            .await
            .unwrap()
    }
    let connection = std::env::var("DCS_TEST_SQL").unwrap();
    assert!(connection.contains("127.0.0.1,11433"));
    let cluster = format!("lost-reply-{}", uuid::Uuid::new_v4());
    let sql = SqlAuthority::new(
        connection.replace("127.0.0.1,11433", &format!("127.0.0.1,{port}")),
        cluster.clone(),
        "reply".into(),
        "http://127.0.0.1:19997".into(),
    );
    let state = fixture(Some(sql.clone())).await;
    let old = state.current();
    let operation = sql
        .apply("reply", "retained-ack", 1, "reload", &json!({}))
        .await
        .unwrap();
    let operation_id = uuid::Uuid::parse_str(operation["operation_id"].as_str().unwrap()).unwrap();
    let (signal, release) = pause(&state);
    let work = tokio::spawn({
        let state = state.clone();
        async move { state.rebuild(Some(1)).await }
    });
    entered(&signal).await;
    *state.runtime.test_pause.lock().unwrap() = None;
    let mut blocker = admin().await;
    let mut observer = admin().await;
    let blocker_id=blocker.simple_query(format!("BEGIN TRAN; UPDATE dcs.Clusters SET UpdatedUtc=UpdatedUtc WHERE ClusterId=N'{cluster}'; SELECT @@SPID AS Id")).await.unwrap().into_row().await.unwrap().unwrap().get::<i16,_>(0).unwrap();
    release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(5),async {
        loop {
            let waiting=observer.simple_query(format!("SELECT COUNT(*) FROM sys.dm_exec_requests r CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) t WHERE r.blocking_session_id={blocker_id} AND t.text LIKE '%dcs.Publish%' ")).await.unwrap().into_row().await.unwrap().unwrap().get::<i32,_>(0).unwrap();
            if waiting>0{break;}tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    hold.store(true, Ordering::Release);
    blocker
        .simple_query("COMMIT")
        .await
        .unwrap()
        .into_results()
        .await
        .unwrap();
    let committed_generation = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let head = observer
                .simple_query(format!(
                    "SELECT HeadGeneration FROM dcs.Clusters WHERE ClusterId=N'{cluster}'"
                ))
                .await
                .unwrap()
                .into_row()
                .await
                .unwrap()
                .unwrap()
                .get::<i64, _>(0)
                .unwrap() as u64;
            if head > old.snapshot(1).unwrap().meta.generation {
                break head;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_secs(2 * state.runtime.options.policy.lease_check_timeout_seconds + 3),
            work
        )
        .await
        .unwrap()
        .unwrap()
        .is_err()
    );
    assert_eq!(state.current().manifest.snapshots, old.manifest.snapshots);
    assert_eq!(
        state.runtime.pending_publications().unwrap()[0].snapshots[0].generation,
        committed_generation
    );
    hold.store(false, Ordering::Release);
    sql.lease().await.unwrap();
    let committed = sql.latest.read().unwrap().clone().unwrap();
    state
        .runtime
        .catch_up_available(committed.clone(), Some(&old))
        .await
        .unwrap();
    assert_eq!(
        state.current().snapshot(1).unwrap().meta.generation,
        committed_generation
    );
    let status = sql.operation(operation_id, "reply", false).await.unwrap();
    assert_eq!(status["state"], "committed");
    assert_eq!(status["activation_generation"], committed_generation);
    state.runtime.retention_cycle().await.unwrap();
    assert!(state.runtime.pending_publications().unwrap().is_empty());
    assert!(sql.reserve().await.unwrap().0 > committed_generation);
    bridge.abort();
}

#[tokio::test]
#[ignore = "requires isolated restricted SQL fixture"]
async fn sql_concurrent_publications_preserve_reservation_order_and_newer_intents() {
    let sql = SqlAuthority::new(
        std::env::var("DCS_TEST_SQL").unwrap(),
        format!("concurrent-{}", uuid::Uuid::new_v4()),
        "fixture".into(),
        "http://127.0.0.1:19996".into(),
    );
    let state = fixture(Some(sql.clone())).await;
    let old = state.current();
    sql.apply("test", "first", 1, "reload", &json!({}))
        .await
        .unwrap();
    let (signal, release) = pause(&state);
    let first = tokio::spawn({
        let state = state.clone();
        async move { state.rebuild(Some(1)).await }
    });
    entered(&signal).await;
    sql.apply("test", "newer", 1, "reload", &json!({}))
        .await
        .unwrap();
    sql.apply("test", "third", 3, "reload", &json!({}))
        .await
        .unwrap();
    let second = tokio::spawn({
        let state = state.clone();
        async move { state.rebuild(Some(3)).await }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while state.runtime.build_scheduler.usage().0 != 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(
        !second.is_finished(),
        "later SQL publication overtook reserved generation"
    );
    release.add_permits(1);
    let first = first.await.unwrap().unwrap();
    let second = second.await.unwrap().unwrap();
    assert!(first < second);
    assert_eq!(state.current().snapshot(1).unwrap().meta.generation, first);
    assert_eq!(state.current().snapshot(3).unwrap().meta.generation, second);
    assert!(
        sql.pending().await.unwrap().contains(&1),
        "newer intent was incorrectly satisfied"
    );
    assert!(!sql.pending().await.unwrap().contains(&3));
    assert_eq!(
        Store::recover(state.runtime.root())
            .unwrap()
            .manifest
            .snapshots,
        state.current().manifest.snapshots
    );
    assert!(old.snapshot(1).unwrap().meta.generation < first);
}
