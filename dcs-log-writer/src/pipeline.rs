mod tvp;
use crate::{
    config::Runtime,
    mapping::Prepared,
    state::{inc, number, State},
};
use anyhow::{ensure, Context, Result};
use rdkafka::{
    client::ClientContext,
    consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance},
    producer::{FutureProducer, FutureRecord},
    ClientConfig, Message, Offset, TopicPartitionList,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
        mpsc as sync, Arc,
    },
    time::{Duration, Instant},
};
use tiberius::{AuthMethod, Client, Config};
use tokio::{
    net::TcpStream,
    sync::{mpsc, oneshot, Mutex},
    task::JoinHandle,
};
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

type Sql = Client<Compat<TcpStream>>;
#[derive(Clone)]
pub struct Ack {
    epoch: u64,
    topic: String,
    partition: i32,
    offset: i64,
}
pub struct Raw {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub payload: Vec<u8>,
    ack: sync::Sender<Ack>,
    epoch: u64,
}
impl Raw {
    fn complete(&self) {
        let _ = self.ack.send(Ack {
            epoch: self.epoch,
            topic: self.topic.clone(),
            partition: self.partition,
            offset: self.offset,
        });
    }
}
pub struct WriteItem {
    raw: Raw,
    prepared: Prepared,
}
pub enum WriterCommand {
    Item(Box<WriteItem>),
    Flush(oneshot::Sender<Result<(), String>>),
    Reserve(i64, oneshot::Sender<Result<(i64, i64), String>>),
    Shutdown(oneshot::Sender<Result<(), String>>),
}
pub struct Keys {
    next: AtomicI64,
    end: AtomicI64,
    lock: Mutex<()>,
    writer: mpsc::Sender<WriterCommand>,
    state: Arc<State>,
    block_size: i64,
}
impl Keys {
    pub async fn reserve(&self) -> Result<()> {
        let _guard = self.lock.lock().await;
        self.reserve_locked().await
    }
    async fn reserve_locked(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.writer
            .send(WriterCommand::Reserve(self.block_size, tx))
            .await?;
        let (start, end) = rx.await?.map_err(anyhow::Error::msg)?;
        self.end.store(end, Ordering::SeqCst);
        self.next.store(start, Ordering::SeqCst);
        self.state.metrics.block_end.store(end, Ordering::Relaxed);
        self.state.metrics.next_key.store(start, Ordering::Relaxed);
        Ok(())
    }
    pub async fn allocate(&self, count: usize) -> Result<Vec<i64>> {
        // Serialize allocation with range replacement; counter remains AtomicI64 and never rolls back.
        let _guard = self.lock.lock().await;
        let mut out = Vec::with_capacity(count);
        while out.len() < count {
            if self.next.load(Ordering::SeqCst) >= self.end.load(Ordering::SeqCst) {
                if self.end.load(Ordering::SeqCst) > 0 {
                    inc(&self.state.metrics.key_exhaustions, 1);
                }
                self.reserve_locked().await?;
            }
            let id = self.next.fetch_add(1, Ordering::SeqCst);
            out.push(id);
        }
        self.state
            .metrics
            .next_key
            .store(self.next.load(Ordering::SeqCst), Ordering::Relaxed);
        if let Some(key) = out.last() {
            self.state.metrics.last_key.store(*key, Ordering::Relaxed);
        }
        let mut details = self.state.details.lock().unwrap();
        for id in &out {
            details.recent_keys.push_back(id.to_string());
        }
        while details.recent_keys.len() > 8 {
            details.recent_keys.pop_front();
        }
        Ok(out)
    }
}
pub struct Pipeline {
    stop: Arc<AtomicBool>,
    force: Arc<AtomicBool>,
    consumers: Vec<JoinHandle<()>>,
    workers: Vec<JoinHandle<()>>,
    writer: JoinHandle<()>,
    tx: mpsc::Sender<WriterCommand>,
    timeout: Duration,
}
impl Pipeline {
    pub async fn start(state: Arc<State>) -> Result<Self> {
        let runtime = state.config().document.runtime.clone();
        state
            .metrics
            .workers_expected
            .store(runtime.workers as u64, Ordering::Relaxed);
        state.metrics.workers_active.store(0, Ordering::Relaxed);
        state.metrics.next_key.store(0, Ordering::Relaxed);
        state.metrics.block_end.store(0, Ordering::Relaxed);
        let stop = Arc::new(AtomicBool::new(false));
        let force = Arc::new(AtomicBool::new(false));
        let (tx, rx) = mpsc::channel(runtime.batch_channel_cap);
        let (raw_tx, raw_rx) = mpsc::channel(runtime.raw_channel_cap);
        let raw_rx = Arc::new(Mutex::new(raw_rx));
        let keys = Arc::new(Keys {
            next: AtomicI64::new(0),
            end: AtomicI64::new(0),
            lock: Mutex::new(()),
            writer: tx.clone(),
            state: state.clone(),
            block_size: runtime.key_block_size,
        });
        let writer = tokio::spawn(writer_loop(
            state.clone(),
            runtime.clone(),
            rx,
            force.clone(),
        ));
        *state.writer.write().await = Some(tx.clone());
        *state.keys.write().await = Some(keys.clone());
        let mut workers = vec![];
        for _ in 0..runtime.workers {
            let s = state.clone();
            let r = raw_rx.clone();
            let w = tx.clone();
            let k = keys.clone();
            let f = force.clone();
            workers.push(tokio::spawn(async move { worker(s, r, w, k, f).await }));
        }
        let mut consumers = vec![];
        for id in 0..runtime.consumers {
            let s = state.clone();
            let r = runtime.clone();
            let tx = raw_tx.clone();
            let stop = stop.clone();
            let force = force.clone();
            consumers.push(tokio::task::spawn_blocking(move || {
                consumer_loop(id, s, r, tx, stop, force)
            }));
        }
        drop(raw_tx);
        state.running.store(true, Ordering::Relaxed);
        state.draining.store(false, Ordering::Relaxed);
        state.event(
            "LIFECYCLE",
            "INFO",
            format!(
                "Pipeline started: {} consumers, {} workers, one SQL writer",
                runtime.consumers, runtime.workers
            ),
        );
        Ok(Self {
            stop,
            force,
            consumers,
            workers,
            writer,
            tx,
            timeout: Duration::from_millis(runtime.shutdown_timeout_ms),
        })
    }
    pub async fn finish(mut self, state: Arc<State>) -> Result<()> {
        state.draining.store(true, Ordering::Relaxed);
        state.running.store(false, Ordering::Relaxed);
        self.stop.store(true, Ordering::SeqCst);
        let (wake, _) = oneshot::channel();
        let _ = self.tx.try_send(WriterCommand::Flush(wake));
        let drain = async {
            state.event(
                "LIFECYCLE",
                "INFO",
                "Draining consumer ownership and acknowledgements",
            );
            for h in &mut self.consumers {
                h.await.context("consumer join")?;
            }
            state.event(
                "LIFECYCLE",
                "INFO",
                "Consumers stopped; finishing transformation workers",
            );
            for h in &mut self.workers {
                h.await.context("worker join")?;
            }
            state.event(
                "LIFECYCLE",
                "INFO",
                "Workers stopped; flushing final SQL batch",
            );
            let (tx, rx) = oneshot::channel();
            self.tx.send(WriterCommand::Shutdown(tx)).await?;
            rx.await?.map_err(anyhow::Error::msg)?;
            (&mut self.writer).await?;
            Ok::<(), anyhow::Error>(())
        };
        let result = tokio::time::timeout(self.timeout, drain).await;
        *state.writer.write().await = None;
        *state.keys.write().await = None;
        match result {
            Ok(r) => {
                r?;
                state.event(
                    "LIFECYCLE",
                    "INFO",
                    "Pipeline drained, SQL flushed, durable offsets committed",
                );
                Ok(())
            }
            Err(_) => {
                self.force.store(true, Ordering::SeqCst);
                for h in &self.workers {
                    h.abort();
                }
                self.writer.abort();
                let _ = self.writer.await;
                for h in self.workers {
                    let _ = h.await;
                }
                for h in self.consumers {
                    let _ = h.await;
                }
                state.event(
                    "LIFECYCLE",
                    "ERROR",
                    "Shutdown timeout: uncommitted messages will replay; writer connection dropped",
                );
                anyhow::bail!("shutdown drain timed out")
            }
        }
    }
}
type CommitNotice = (bool, Vec<(String, i32, i64)>);
type PendingCommit = (u64, Vec<(String, i32, i64)>, Instant);
struct KafkaContext {
    commits: sync::Sender<CommitNotice>,
    epoch: Arc<AtomicU64>,
    state: Arc<State>,
}
impl ClientContext for KafkaContext {
    fn stats(&self, statistics: rdkafka::statistics::Statistics) {
        let mut details = self.state.details.lock().unwrap();
        for (name, topic) in statistics.topics {
            for (partition, p) in topic.partitions {
                if partition >= 0 && p.committed_offset >= 0 {
                    let key = format!("{name}:{partition}");
                    let previous = details
                        .committed_offsets
                        .get(&key)
                        .and_then(|s| s.parse::<i64>().ok())
                        .unwrap_or(-1);
                    details
                        .committed_offsets
                        .insert(key, p.committed_offset.max(previous).to_string());
                }
                if partition >= 0
                    && p.fetch_state == "active"
                    && p.hi_offset >= 0
                    && p.committed_offset >= 0
                {
                    let key = format!("{name}:{partition}");
                    details.high_offsets.insert(key.clone(), p.hi_offset);
                    details
                        .lag
                        .insert(key, (p.hi_offset - p.committed_offset).max(0));
                }
            }
        }
    }
}
impl ConsumerContext for KafkaContext {
    fn commit_callback(
        &self,
        result: rdkafka::error::KafkaResult<()>,
        offsets: &TopicPartitionList,
    ) {
        let values = offsets
            .elements()
            .iter()
            .filter_map(|e| {
                if let Offset::Offset(o) = e.offset() {
                    Some((e.topic().to_owned(), e.partition(), o))
                } else {
                    None
                }
            })
            .collect();
        let _ = self.commits.send((result.is_ok(), values));
    }
    fn pre_rebalance<'a>(&self, _: &BaseConsumer<Self>, _: &Rebalance<'a>) {
        self.epoch.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Default)]
pub struct OffsetTracker {
    pending: BTreeMap<(String, i32), VecDeque<(i64, bool)>>,
}
impl OffsetTracker {
    fn register(&mut self, topic: &str, partition: i32, offset: i64) {
        self.pending
            .entry((topic.into(), partition))
            .or_default()
            .push_back((offset, false));
    }
    fn ack(&mut self, topic: &str, partition: i32, offset: i64) {
        if let Some(q) = self.pending.get_mut(&(topic.into(), partition)) {
            if let Some(item) = q.iter_mut().find(|(o, _)| *o == offset) {
                item.1 = true;
            }
        }
    }
    fn candidates(&self) -> Vec<(String, i32, i64)> {
        self.pending
            .iter()
            .filter_map(|((t, p), q)| {
                q.iter()
                    .take_while(|(_, ok)| *ok)
                    .last()
                    .map(|(o, _)| (t.clone(), *p, *o + 1))
            })
            .collect()
    }
    fn committed(&mut self, topic: &str, partition: i32, next: i64) {
        if let Some(q) = self.pending.get_mut(&(topic.into(), partition)) {
            while q.front().is_some_and(|(o, _)| *o < next) {
                q.pop_front();
            }
        }
    }
    fn empty(&self) -> bool {
        self.pending.values().all(VecDeque::is_empty)
    }
}
fn consumer_loop(
    id: usize,
    state: Arc<State>,
    runtime: Runtime,
    raw_tx: mpsc::Sender<Raw>,
    stop: Arc<AtomicBool>,
    force: Arc<AtomicBool>,
) {
    let result = (|| -> Result<()> {
        let epoch = Arc::new(AtomicU64::new(0));
        let mut cfg = ClientConfig::new();
        for (k, v) in &runtime.kafka_settings {
            cfg.set(k, v);
        }
        cfg.set("bootstrap.servers", &runtime.brokers)
            .set("group.id", &runtime.consumer_group)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set(
                "auto.offset.reset",
                runtime
                    .kafka_settings
                    .get("auto.offset.reset")
                    .map(String::as_str)
                    .unwrap_or("earliest"),
            )
            .set("partition.assignment.strategy", "range")
            .set("statistics.interval.ms", "1000")
            .set(
                "queued.max.messages.kbytes",
                ((runtime.raw_channel_cap * runtime.max_message_bytes / 1024).clamp(1024, 65536))
                    .to_string(),
            );
        let (commit_tx, commit_rx) = sync::channel::<CommitNotice>();
        let consumer: BaseConsumer<KafkaContext> = cfg.create_with_context(KafkaContext {
            commits: commit_tx,
            epoch: epoch.clone(),
            state: state.clone(),
        })?;
        let topics: Vec<_> = runtime.topic.split(',').collect();
        consumer.subscribe(&topics)?;
        let (ack_tx, ack_rx) = sync::channel::<Ack>();
        let mut tracker = OffsetTracker::default();
        let mut local = VecDeque::new();
        let mut current_epoch = 0;
        let mut committing: Option<PendingCommit> = None;
        let mut paused = false;
        let mut next_probe = Instant::now();
        state.details.lock().unwrap().consumers.insert(id, false);
        loop {
            if force.load(Ordering::SeqCst) {
                break;
            }
            let generation = epoch.load(Ordering::SeqCst);
            if generation != current_epoch {
                tracker = OffsetTracker::default();
                committing = None;
                state
                    .metrics
                    .raw_depth
                    .fetch_sub(local.len() as u64, Ordering::Relaxed);
                local.clear();
                current_epoch = generation;
                paused = false;
                state.event("KAFKA","INFO",format!("Consumer {id} rebalance generation {generation}; stale acknowledgements discarded"));
            }
            while let Ok(ack) = ack_rx.try_recv() {
                if ack.epoch == current_epoch {
                    tracker.ack(&ack.topic, ack.partition, ack.offset);
                }
            }
            while let Ok((success, offsets)) = commit_rx.try_recv() {
                if let Some((generation, expected, _)) = &committing {
                    if *generation == current_epoch && *expected == offsets {
                        if success {
                            for (topic, partition, next) in &offsets {
                                tracker.committed(topic, *partition, *next);
                                let key = format!("{topic}:{partition}");
                                let mut details = state.details.lock().unwrap();
                                details
                                    .committed_offsets
                                    .insert(key.clone(), next.to_string());
                                if let Some(high) = details.high_offsets.get(&key).copied() {
                                    details.lag.insert(key, (high - next).max(0));
                                }
                            }
                        } else {
                            state.event(
                                "KAFKA",
                                "WARN",
                                "Offset commit failed; durable candidate retained for retry",
                            );
                        }
                        committing = None;
                    } else {
                        state.event("OFFSET","WARN",format!("Commit callback mismatch: generation={generation}/{current_epoch}, expected={expected:?}, received={offsets:?}"));
                    }
                }
            }
            // Some librdkafka versions do not emit manual async commit events.
            // Its statistics expose broker-confirmed committed offsets, never the
            // merely requested/stored offset. Use that confirmation as a fallback.
            let confirmed = committing
                .as_ref()
                .is_some_and(|(generation, expected, _)| {
                    let details = state.details.lock().unwrap();
                    *generation == current_epoch
                        && expected.iter().all(|(topic, partition, next)| {
                            details
                                .committed_offsets
                                .get(&format!("{topic}:{partition}"))
                                .and_then(|s| s.parse::<i64>().ok())
                                .is_some_and(|known| known >= *next)
                        })
                });
            if confirmed {
                if let Some((_, offsets, _)) = committing.take() {
                    for (topic, partition, next) in offsets {
                        tracker.committed(&topic, partition, next);
                    }
                }
            }
            if committing
                .as_ref()
                .is_some_and(|(_, _, at)| at.elapsed() > Duration::from_secs(5))
            {
                committing = None;
            }
            if committing.is_none() {
                let candidates = tracker.candidates();
                if !candidates.is_empty() {
                    let mut offsets = TopicPartitionList::new();
                    for (topic, partition, next) in &candidates {
                        offsets.add_partition_offset(topic, *partition, Offset::Offset(*next))?;
                    }
                    match consumer.commit(&offsets, CommitMode::Async) {
                        Ok(()) => committing = Some((current_epoch, candidates, Instant::now())),
                        Err(e) => {
                            state.event("KAFKA", "WARN", format!("Offset commit will retry: {e}"))
                        }
                    }
                }
            }
            while let Some(raw) = local.pop_front() {
                match raw_tx.try_send(raw) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(raw)) => {
                        local.push_front(raw);
                        break;
                    }
                    Err(_) => anyhow::bail!("processing channel closed"),
                }
            }
            let stopping = stop.load(Ordering::SeqCst);
            let should_pause = stopping || !local.is_empty();
            if should_pause && !paused {
                consumer.pause(&consumer.assignment()?)?;
                paused = true;
            }
            if !should_pause && paused {
                consumer.resume(&consumer.assignment()?)?;
                paused = false;
            }
            if stopping && tracker.empty() && local.is_empty() {
                break;
            }
            if Instant::now() >= next_probe {
                let healthy = consumer
                    .fetch_metadata(None, Duration::from_secs(2))
                    .is_ok();
                state.details.lock().unwrap().consumers.insert(id, healthy);
                next_probe = Instant::now() + Duration::from_secs(5);
                if let Ok(assignment) = consumer.assignment() {
                    state.details.lock().unwrap().assignments.insert(
                        id,
                        assignment
                            .elements()
                            .iter()
                            .map(|p| format!("{}:{}", p.topic(), p.partition()))
                            .collect(),
                    );
                }
            }
            if let Some(message) = consumer.poll(Duration::from_millis(10)) {
                match message {
                    Ok(msg) => {
                        let e = epoch.load(Ordering::SeqCst);
                        if e != current_epoch {
                            tracker = OffsetTracker::default();
                            committing = None;
                            state
                                .metrics
                                .raw_depth
                                .fetch_sub(local.len() as u64, Ordering::Relaxed);
                            local.clear();
                            current_epoch = e;
                            paused = false;
                        }
                        if stopping {
                            continue;
                        } // Never register/commit newly fetched records during draining.
                        tracker.register(msg.topic(), msg.partition(), msg.offset());
                        let raw = Raw {
                            topic: msg.topic().into(),
                            partition: msg.partition(),
                            offset: msg.offset(),
                            payload: msg.payload().unwrap_or_default().to_vec(),
                            ack: ack_tx.clone(),
                            epoch: e,
                        };
                        inc(&state.metrics.received, 1);
                        inc(&state.metrics.raw_depth, 1);
                        local.push_back(raw);
                        ensure!(
                            local.len() <= runtime.raw_channel_cap,
                            "consumer local queue exceeded bound; stopping without committing"
                        );
                    }
                    Err(e) => {
                        state.details.lock().unwrap().consumers.insert(id, false);
                        state.event("KAFKA", "WARN", format!("Consumer {id}: {e}"));
                        std::thread::sleep(Duration::from_millis(100));
                    }
                }
            }
        }
        consumer.unsubscribe();
        Ok(())
    })();
    state.details.lock().unwrap().consumers.insert(id, false);
    if let Err(e) = result {
        state.error("consumer", &format!("{e:#}"));
    }
}
async fn worker(
    state: Arc<State>,
    rx: Arc<Mutex<mpsc::Receiver<Raw>>>,
    writer: mpsc::Sender<WriterCommand>,
    keys: Arc<Keys>,
    force: Arc<AtomicBool>,
) {
    inc(&state.metrics.workers_active, 1);
    let _health = WorkerHealth(state.clone());
    loop {
        let Some(raw) = rx.lock().await.recv().await else {
            break;
        };
        state.metrics.raw_depth.fetch_sub(1, Ordering::Relaxed);
        if force.load(Ordering::SeqCst) {
            break;
        }
        let cfg = state.config();
        let payload = raw.payload.clone();
        let r = cfg.document.runtime.clone();
        let prepared = tokio::task::spawn_blocking(move || -> Result<Option<Prepared>> {
            ensure!(
                payload.len() <= r.max_message_bytes,
                "message exceeds maxMessageBytes"
            );
            let header: crate::mapping::Envelope =
                serde_json::from_slice(&payload).context("invalid JSON")?;
            if header.ignored == Some(true) {
                return Ok(None);
            }
            let mapping = cfg
                .mappings
                .get(header.kind)
                .with_context(|| format!("no mapping for type {}", header.kind))?;
            if mapping.mapping.mode == "fixed" {
                ensure!(header.ignored.is_some(), "DoNotStore must be a boolean");
                return Ok(Some(
                    mapping.prepare_fixed_bytes(&payload, r.max_batch_rows)?,
                ));
            }
            let value: Value = serde_json::from_slice(&payload).context("invalid JSON")?;
            if mapping.ignored(&value)? {
                return Ok(None);
            }
            Ok(Some(mapping.prepare(&value, r.max_batch_rows)?))
        })
        .await;
        let result = match prepared {
            Ok(r) => r,
            Err(e) => Err(e.into()),
        };
        match result {
            Ok(None) => {
                inc(&state.metrics.ignored, 1);
                state.event(
                    "DNS",
                    "INFO",
                    format!(
                        "DoNotStore skipped {}:{}:{}",
                        raw.topic, raw.partition, raw.offset
                    ),
                );
                raw.complete();
            }
            Ok(Some(mut prepared)) => {
                if let Err(e) = prepared.metadata(&raw.topic, raw.partition, raw.offset) {
                    state.error("metadata", &e.to_string());
                    break;
                }
                let allocated = loop {
                    match keys.allocate(prepared.key_count).await {
                        Ok(k) => break Some(k),
                        Err(e) => {
                            state.event(
                                "KEY",
                                "WARN",
                                format!("Key allocation waiting for SQL: {e}"),
                            );
                            if force.load(Ordering::SeqCst) {
                                break None;
                            }
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                };
                let Some(allocated) = allocated else { break };
                if let Err(e) = prepared.assign(&allocated) {
                    state.error("keys", &e.to_string());
                    break;
                }
                inc(&state.metrics.batch_depth, 1);
                if writer
                    .send(WriterCommand::Item(Box::new(WriteItem { raw, prepared })))
                    .await
                    .is_err()
                {
                    state.error("writer", "writer channel closed");
                    break;
                }
            }
            Err(e) => {
                let kind = serde_json::from_slice::<Value>(&raw.payload)
                    .ok()
                    .and_then(|v| v.get("type").and_then(Value::as_str).map(str::to_owned))
                    .unwrap_or("unknown".into());
                let error = format!("{e:#}");
                state.error(&kind, &error);
                let s = state.clone();
                let (topic, partition, offset, payload) = (
                    raw.topic.clone(),
                    raw.partition,
                    raw.offset,
                    raw.payload.clone(),
                );
                match tokio::task::spawn_blocking(move || {
                    s.deadletter(topic, partition, offset, payload, error)
                })
                .await
                {
                    Ok(Ok(())) => raw.complete(),
                    _ => {
                        state.error(
                            "deadletter",
                            "cannot durably write dead letter; leaving offset uncommitted",
                        );
                        break;
                    }
                }
            }
        }
    }
}
pub async fn connect(runtime: &Runtime) -> Result<Sql> {
    let mut cfg = Config::from_ado_string(&runtime.sql_conn_string)?;
    let user = std::env::var("SQL_USER")
        .ok()
        .or_else(|| {
            runtime.sql_conn_string.split(';').find_map(|entry| {
                entry.split_once('=').and_then(|(name, value)| {
                    if ["user id", "uid", "user"].contains(&name.trim().to_lowercase().as_str()) {
                        Some(value.trim().to_owned())
                    } else {
                        None
                    }
                })
            })
        })
        .unwrap_or("sa".into());
    let password = std::env::var("SQL_PASSWORD").unwrap_or("DemoOnly_Strong_Pass123!".into());
    cfg.authentication(AuthMethod::sql_server(user, password));
    if let Ok(host) = std::env::var("SQL_HOST") {
        cfg.host(host);
    }
    if let Ok(port) = std::env::var("SQL_PORT") {
        cfg.port(port.parse()?);
    }
    let tcp =
        tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(cfg.get_addr())).await??;
    tcp.set_nodelay(true)?;
    let mut sql = tokio::time::timeout(
        Duration::from_secs(5),
        Client::connect(cfg, tcp.compat_write()),
    )
    .await??;
    if runtime.key_mode == "in_memory_block" {
        let row=sql.query("DECLARE @result int; EXEC @result=sys.sp_getapplock @Resource=N'PulseBridge:PrimaryKeyOwner', @LockMode='Exclusive', @LockOwner='Session', @LockTimeout=0; SELECT @result",&[]).await?.into_row().await?.context("missing lock result")?;
        ensure!(row.get::<i32,_>(0).is_some_and(|n|n>=0),"primary mode already owned by another instance; select sql_emergency_block for multiple instances");
    }
    sql.simple_query("IF OBJECT_ID('dbo.IngestionReceipts') IS NULL THROW 51000, 'Run sql/init.sql before starting', 1;").await?.into_results().await?;
    Ok(sql)
}
async fn writer_loop(
    state: Arc<State>,
    runtime: Runtime,
    mut rx: mpsc::Receiver<WriterCommand>,
    force: Arc<AtomicBool>,
) {
    let _health = WriterHealth(state.clone());
    let mut sql: Option<Sql> = None;
    let mut batch = Vec::new();
    let mut first: Option<Instant> = None;
    let mut probe = tokio::time::interval(Duration::from_secs(3));
    loop {
        let mut wait = first
            .map(|i| Duration::from_millis(runtime.max_batch_wait_ms).saturating_sub(i.elapsed()))
            .unwrap_or(Duration::from_secs(86400));
        if state.draining.load(Ordering::Relaxed) && first.is_some() {
            wait = Duration::ZERO;
        }
        let command = tokio::select! {c=rx.recv()=>c,_=tokio::time::sleep(wait),if first.is_some()=>{
            let reason=if state.draining.load(Ordering::Relaxed){"SHUTDOWN_DRAIN"}else{"TIMER"};
            if flush(&state,&runtime,&mut sql,&mut batch,reason,&force).await.is_err(){break}first=None;continue;
        },_=probe.tick()=>{
            state.metrics.batch_age_ms.store(first.map(|i|i.elapsed().as_millis() as u64).unwrap_or(0),Ordering::Relaxed);
            if sql.is_none(){match connect(&runtime).await {Ok(c)=>{sql=Some(c);state.sql_ready.store(true,Ordering::Relaxed);state.event("SQL","INFO","SQL writer connected");},Err(e)=>{state.sql_ready.store(false,Ordering::Relaxed);state.event("SQL","WARN",format!("SQL unavailable: {e}"));}}}
            else {let result=tokio::time::timeout(Duration::from_secs(5),async{sql.as_mut().unwrap().simple_query("SELECT 1").await?.into_results().await}).await;if !matches!(result,Ok(Ok(_))){sql=None;state.sql_ready.store(false,Ordering::Relaxed);}}
            continue;
        }};
        match command {
            Some(WriterCommand::Item(item)) => {
                state.metrics.batch_depth.fetch_sub(1, Ordering::Relaxed);
                let rows = item.prepared.key_count;
                if !batch.is_empty()
                    && number(&state.metrics.current_batch_rows) + rows as u64
                        > runtime.max_batch_rows as u64
                {
                    if flush(&state, &runtime, &mut sql, &mut batch, "SIZE", &force)
                        .await
                        .is_err()
                    {
                        break;
                    }
                    first = None;
                }
                if first.is_none() {
                    first = Some(Instant::now());
                }
                batch.push(*item);
                inc(&state.metrics.current_batch_rows, rows as u64);
                if number(&state.metrics.current_batch_rows) >= runtime.min_batch_size as u64
                    || batch.len() >= runtime.min_batch_size
                {
                    if flush(&state, &runtime, &mut sql, &mut batch, "SIZE", &force)
                        .await
                        .is_err()
                    {
                        break;
                    }
                    first = None;
                }
            }
            Some(WriterCommand::Reserve(size, reply)) => {
                let result = async {
                    if sql.is_none() {
                        sql = Some(connect(&runtime).await?);
                    }
                    let row=sql.as_mut().unwrap().query("DECLARE @first sql_variant; EXEC sys.sp_sequence_get_range @sequence_name=N'dbo.DomainKeys', @range_size=@P1, @range_first_value=@first OUTPUT; SELECT CONVERT(bigint,@first)",&[&size]).await?.into_row().await?.context("missing key block")?;
                    let start = row.get::<i64, _>(0).context("missing range start")?;
                    let end = start
                        .checked_add(size)
                        .context("bigint key space exhausted")?;
                    inc(&state.metrics.key_blocks, 1);
                    state.event(
                        "KEY",
                        "INFO",
                        format!(
                            "Reserved bigint block {start}..{} via SQL sequence",
                            end - 1
                        ),
                    );
                    Ok::<_, anyhow::Error>((start, end))
                };
                let result = tokio::time::timeout(Duration::from_secs(10), result)
                    .await
                    .map_err(anyhow::Error::from)
                    .and_then(|r| r);
                if result.is_err() {
                    sql = None;
                    state.sql_ready.store(false, Ordering::Relaxed);
                } else {
                    state.sql_ready.store(true, Ordering::Relaxed);
                }
                let _ = reply.send(result.map_err(|e| format!("{e:#}")));
            }
            Some(WriterCommand::Flush(reply)) => {
                let reason = if state.draining.load(Ordering::Relaxed) {
                    "SHUTDOWN_DRAIN"
                } else {
                    "MANUAL"
                };
                let result = flush(&state, &runtime, &mut sql, &mut batch, reason, &force).await;
                first = None;
                let _ = reply.send(result.map_err(|e| e.to_string()));
            }
            Some(WriterCommand::Shutdown(reply)) => {
                let result =
                    flush(&state, &runtime, &mut sql, &mut batch, "SHUTDOWN", &force).await;
                let _ = reply.send(result.map_err(|e| e.to_string()));
                break;
            }
            None => {
                let _ = flush(&state, &runtime, &mut sql, &mut batch, "SHUTDOWN", &force).await;
                break;
            }
        }
    }
    state.sql_ready.store(false, Ordering::Relaxed);
}
struct WorkerHealth(Arc<State>);
impl Drop for WorkerHealth {
    fn drop(&mut self) {
        self.0
            .metrics
            .workers_active
            .fetch_sub(1, Ordering::Relaxed);
    }
}
struct WriterHealth(Arc<State>);
impl Drop for WriterHealth {
    fn drop(&mut self) {
        self.0.sql_ready.store(false, Ordering::Relaxed);
    }
}
fn q(s: &str) -> String {
    s.split('.')
        .map(|p| format!("[{p}]"))
        .collect::<Vec<_>>()
        .join(".")
}
async fn flush(
    state: &Arc<State>,
    runtime: &Runtime,
    sql: &mut Option<Sql>,
    batch: &mut Vec<WriteItem>,
    reason: &str,
    force: &Arc<AtomicBool>,
) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let started = Instant::now();
    let (inserted, rows) = loop {
        ensure!(!force.load(Ordering::SeqCst), "writer forced shutdown");
        let result = tokio::time::timeout(Duration::from_secs(15), async {
            if sql.is_none() {
                *sql = Some(connect(runtime).await?);
            }
            tvp::write(sql.as_mut().unwrap(), batch).await
        })
        .await;
        match result {
            Ok(Ok(v)) => {
                state.sql_ready.store(true, Ordering::Relaxed);
                break v;
            }
            Ok(Err(error)) if is_row_error(&error) => {
                *sql = None;
                inc(&state.metrics.sql_errors, 1);
                if batch.len() > 1 {
                    let mut tail = batch.split_off(batch.len() / 2);
                    Box::pin(flush(state, runtime, sql, batch, "ISOLATE", force)).await?;
                    Box::pin(flush(state, runtime, sql, &mut tail, "ISOLATE", force)).await?;
                    return Ok(());
                }
                let item = batch.pop().unwrap();
                let s = state.clone();
                let (topic, partition, offset, payload) = (
                    item.raw.topic.clone(),
                    item.raw.partition,
                    item.raw.offset,
                    item.raw.payload.clone(),
                );
                let error = format!("SQL rejected record: {error:#}");
                state.error(&item.prepared.mapping.kind, &error);
                tokio::task::spawn_blocking(move || {
                    s.deadletter(topic, partition, offset, payload, error)
                })
                .await??;
                item.raw.complete();
                state.metrics.current_batch_rows.store(0, Ordering::Relaxed);
                return Ok(());
            }
            other => {
                *sql = None;
                state.sql_ready.store(false, Ordering::Relaxed);
                inc(&state.metrics.sql_errors, 1);
                state.event(
                    "SQL",
                    "ERROR",
                    format!("Batch failed; preserving offsets and retrying: {other:?}"),
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    };
    let micros = started.elapsed().as_micros() as u64;
    inc(&state.metrics.batches, 1);
    inc(&state.metrics.persisted, inserted);
    inc(&state.metrics.replayed, batch.len() as u64 - inserted);
    inc(&state.metrics.rows, rows);
    inc(&state.metrics.sql_micros, micros);
    state
        .metrics
        .last_sql_micros
        .store(micros, Ordering::Relaxed);
    if reason == "SIZE" {
        inc(&state.metrics.by_size, 1);
    }
    if reason == "TIMER" {
        inc(&state.metrics.by_timer, 1);
    }
    {
        let mut d = state.details.lock().unwrap();
        d.last_sp = batch.last().unwrap().prepared.mapping.stored_proc.clone();
        d.last_rows = rows as usize;
    }
    state.event("BATCH","INFO",format!("Single writer committed {} messages ({inserted} new), {rows} rows; trigger={reason}; latency={}ms",batch.len(),micros as f64/1000.0));
    for item in batch.drain(..) {
        item.raw.complete();
    }
    state.metrics.current_batch_rows.store(0, Ordering::Relaxed);
    state.metrics.batch_age_ms.store(0, Ordering::Relaxed);
    Ok(())
}
fn is_row_error(error: &anyhow::Error) -> bool {
    error.chain().any(|e|matches!(e.downcast_ref::<tiberius::error::Error>(),Some(tiberius::error::Error::Server(server)) if [245,515,547,2601,2627,2628,8114,8115,8152].contains(&server.code())))
}
pub async fn publish(runtime: &Runtime, messages: Vec<Value>) -> Result<Vec<Value>> {
    ensure!(
        !messages.is_empty() && messages.len() <= 1000,
        "publish 1..1000 messages"
    );
    let mut cfg = ClientConfig::new();
    for (k, v) in &runtime.kafka_settings {
        if k.starts_with("security.") || k.starts_with("sasl.") || k.starts_with("ssl.") {
            cfg.set(k, v);
        }
    }
    let producer: FutureProducer = cfg
        .set("bootstrap.servers", &runtime.brokers)
        .set("enable.idempotence", "true")
        .set("message.timeout.ms", "10000")
        .create()?;
    let topic = runtime.topic.split(',').next().context("no topic")?;
    let mut results = vec![];
    for message in messages {
        let payload = serde_json::to_string(&message)?;
        ensure!(
            payload.len() <= runtime.max_message_bytes,
            "message too large"
        );
        let key = message
            .get("event_id")
            .or_else(|| message.get("transactionId"))
            .and_then(Value::as_str)
            .unwrap_or("demo");
        let d = producer
            .send(
                FutureRecord::to(topic).key(key).payload(&payload),
                Duration::from_secs(10),
            )
            .await
            .map_err(|(e, _)| e)?;
        results.push(json!({"topic":topic,"partition":d.partition,"offset":d.offset.to_string()}));
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn offset_gap_blocks_commit_until_durable() {
        let mut t = OffsetTracker::default();
        t.register("a", 0, 10);
        t.register("a", 0, 12);
        t.register("a", 0, 13);
        t.ack("a", 0, 13);
        assert!(t.candidates().is_empty());
        t.ack("a", 0, 10);
        assert_eq!(t.candidates(), vec![("a".into(), 0, 11)]);
        t.committed("a", 0, 11);
        assert!(t.candidates().is_empty());
        t.ack("a", 0, 12);
        assert_eq!(t.candidates(), vec![("a".into(), 0, 14)]);
    }
}
