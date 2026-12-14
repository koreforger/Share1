use crate::config::{Compiled, Document};
use crate::pipeline::WriterCommand;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, VecDeque},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering},
        Arc, Mutex, RwLock,
    },
    time::Instant,
};
use tokio::sync::{mpsc, oneshot};

#[derive(Default)]
pub struct Metrics {
    pub workers_active: AtomicU64,
    pub workers_expected: AtomicU64,
    pub received: AtomicU64,
    pub ignored: AtomicU64,
    pub errors: AtomicU64,
    pub persisted: AtomicU64,
    pub replayed: AtomicU64,
    pub rows: AtomicU64,
    pub batches: AtomicU64,
    pub by_size: AtomicU64,
    pub by_timer: AtomicU64,
    pub sql_errors: AtomicU64,
    pub sql_micros: AtomicU64,
    pub last_sql_micros: AtomicU64,
    pub key_blocks: AtomicU64,
    pub key_exhaustions: AtomicU64,
    pub raw_depth: AtomicU64,
    pub batch_depth: AtomicU64,
    pub current_batch_rows: AtomicU64,
    pub batch_age_ms: AtomicU64,
    pub next_key: AtomicI64,
    pub last_key: AtomicI64,
    pub block_end: AtomicI64,
}
pub fn number(n: &AtomicU64) -> u64 {
    n.load(Ordering::Relaxed)
}
pub fn inc(n: &AtomicU64, v: u64) {
    n.fetch_add(v, Ordering::Relaxed);
}
#[derive(Clone, Serialize)]
pub struct Event {
    pub seq: u64,
    pub ts: String,
    pub cat: String,
    pub level: String,
    pub msg: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeadLetter {
    pub id: u64,
    pub ts: String,
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    pub error: String,
    pub payload: Vec<u8>,
}
#[derive(Default)]
pub struct Details {
    pub logs: VecDeque<Event>,
    pub recent_keys: VecDeque<String>,
    pub consumers: BTreeMap<usize, bool>,
    pub lag: BTreeMap<String, i64>,
    pub high_offsets: BTreeMap<String, i64>,
    pub assignments: BTreeMap<usize, Vec<String>>,
    pub committed_offsets: BTreeMap<String, String>,
    pub errors_by_type: BTreeMap<String, u64>,
    pub last_error: Option<String>,
    pub last_sp: String,
    pub last_rows: usize,
    pub events_sequence: u64,
}
pub struct State {
    pub active: RwLock<Arc<Compiled>>,
    pub saved: tokio::sync::Mutex<Document>,
    pub path: PathBuf,
    pub metrics: Metrics,
    pub details: Mutex<Details>,
    pub dead_letters: Mutex<VecDeque<DeadLetter>>,
    pub dead_letter_store: Mutex<crate::deadletter::Store>,
    pub started: Instant,
    pub running: AtomicBool,
    pub sql_ready: AtomicBool,
    pub draining: AtomicBool,
    pub restarting: AtomicBool,
    pub writer: tokio::sync::RwLock<Option<mpsc::Sender<WriterCommand>>>,
    pub keys: tokio::sync::RwLock<Option<Arc<crate::pipeline::Keys>>>,
    pub restart: mpsc::Sender<oneshot::Sender<Result<(), String>>>,
    pub token: Option<String>,
}
impl State {
    pub fn new(
        doc: Document,
        path: PathBuf,
        restart: mpsc::Sender<oneshot::Sender<Result<(), String>>>,
        token: Option<String>,
    ) -> anyhow::Result<Arc<Self>> {
        let data_dir = PathBuf::from(std::env::var("DATA_DIR").unwrap_or("data".into()));
        std::fs::create_dir_all(&data_dir)?;
        let (dead_letter_store, dead_letters) = crate::deadletter::Store::open(&data_dir)?;
        Ok(Arc::new(Self {
            active: RwLock::new(Arc::new(doc.compile()?)),
            saved: tokio::sync::Mutex::new(doc),
            path,
            metrics: Metrics::default(),
            details: Mutex::new(Details::default()),
            dead_letters: Mutex::new(dead_letters),
            dead_letter_store: Mutex::new(dead_letter_store),
            started: Instant::now(),
            running: AtomicBool::new(false),
            sql_ready: AtomicBool::new(false),
            draining: AtomicBool::new(false),
            restarting: AtomicBool::new(false),
            writer: tokio::sync::RwLock::new(None),
            keys: tokio::sync::RwLock::new(None),
            restart,
            token,
        }))
    }
    pub fn config(&self) -> Arc<Compiled> {
        self.active.read().unwrap().clone()
    }
    pub fn event(&self, cat: &str, level: &str, msg: impl Into<String>) {
        let msg = msg.into();
        match level {
            "ERROR" => tracing::error!(category=cat,message=%msg),
            "WARN" => tracing::warn!(category=cat,message=%msg),
            _ => tracing::info!(category=cat,message=%msg),
        }
        let mut d = self.details.lock().unwrap();
        d.events_sequence += 1;
        let seq = d.events_sequence;
        if level == "ERROR" {
            d.last_error = Some(msg.clone())
        }
        d.logs.push_back(Event {
            seq,
            ts: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
            cat: cat.into(),
            level: level.into(),
            msg,
        });
        while d.logs.len() > 500 {
            d.logs.pop_front();
        }
    }
    pub fn error(&self, kind: &str, error: &str) {
        inc(&self.metrics.errors, 1);
        *self
            .details
            .lock()
            .unwrap()
            .errors_by_type
            .entry(kind.into())
            .or_default() += 1;
        self.event("ERROR", "ERROR", format!("type={kind}: {error}"));
    }
    pub fn deadletter(
        &self,
        topic: String,
        partition: i32,
        offset: i64,
        payload: Vec<u8>,
        error: String,
    ) -> anyhow::Result<()> {
        let mut store = self.dead_letter_store.lock().unwrap();
        let last = self
            .dead_letters
            .lock()
            .unwrap()
            .back()
            .map(|v| v.id)
            .unwrap_or(0);
        let id = (chrono::Utc::now().timestamp_micros() as u64).max(last.saturating_add(1));
        let item = DeadLetter {
            id,
            ts: chrono::Utc::now().to_rfc3339(),
            topic,
            partition,
            offset,
            error,
            payload,
        };
        store.append(
            &item,
            self.config().document.runtime.dead_letter_max_file_bytes,
        )?;
        let mut q = self.dead_letters.lock().unwrap();
        q.push_back(item);
        while q.len() > 200 {
            q.pop_front();
        }
        Ok(())
    }
    pub fn ready(&self) -> bool {
        self.running.load(Ordering::Relaxed)
            && number(&self.metrics.workers_active) == number(&self.metrics.workers_expected)
            && number(&self.metrics.workers_expected) > 0
            && self.sql_ready.load(Ordering::Relaxed)
            && !self.draining.load(Ordering::Relaxed)
            && {
                let d = self.details.lock().unwrap();
                !d.consumers.is_empty()
                    && d.consumers.values().all(|b| *b)
                    && d.assignments.values().any(|a| !a.is_empty())
            }
    }
    pub async fn snapshot(&self) -> Value {
        let cfg = self.config();
        let saved = self.saved.lock().await;
        let m = &self.metrics;
        let d = self.details.lock().unwrap();
        let seconds = self.started.elapsed().as_secs_f64().max(1.0);
        let batches = number(&m.batches);
        let current = m.next_key.load(Ordering::Relaxed);
        let end = m.block_end.load(Ordering::Relaxed);
        let mappings: Vec<_> = saved
            .mappings
            .iter()
            .map(|m| {
                let mut v = serde_json::to_value(m).unwrap();
                v["hasFixedStruct"] = json!(crate::config::has_fixed(&m.kind));
                v
            })
            .collect();
        json!({"version":env!("CARGO_PKG_VERSION"),"ready":self.ready_without_lock(&d),"running":self.running.load(Ordering::Relaxed),"sqlReady":self.sql_ready.load(Ordering::Relaxed),"draining":self.draining.load(Ordering::Relaxed),"uptimeSeconds":seconds as u64,
          "runtime":cfg.document.runtime,"savedRuntime":saved.runtime,"revision":saved.revision,"activeRevision":cfg.document.revision,"restartPending":saved.revision!=cfg.document.revision,"restartReason":if saved.revision!=cfg.document.revision{"Saved configuration is staged. Reload mappings or restart the pipeline to activate it."}else{""},"mappings":mappings,
          "keyGen":{"currentKeyStr":m.last_key.load(Ordering::Relaxed).to_string(),"nextKeyStr":current.to_string(),"blockEndStr":end.saturating_sub(1).max(0).to_string(),"remainingInBlock":end.saturating_sub(current).max(0).to_string(),"blocksReserved":number(&m.key_blocks),"recentKeysStr":d.recent_keys},
          "metrics":{"totalMsgs":number(&m.received),"droppedMsgs":number(&m.ignored),"parseErrors":number(&m.errors),"persistedMsgs":number(&m.persisted),"replayedMsgs":number(&m.replayed),"msgRate":number(&m.received) as f64/seconds,"flushRate":batches as f64/seconds,"avgBatchSize":if batches>0{number(&m.rows) as f64/batches as f64}else{0.0},"sqlLatencyMs":number(&m.last_sql_micros) as f64/1000.0,"sqlErrors":number(&m.sql_errors),"writerQueueDepth":number(&m.batch_depth),"rawQueueDepth":number(&m.raw_depth),"batchQueueDepth":number(&m.batch_depth),"currentBatchRows":number(&m.current_batch_rows),"currentBatchAgeMs":number(&m.batch_age_ms),"flushesBySize":number(&m.by_size),"flushesByTimer":number(&m.by_timer),"lastSpName":d.last_sp,"lastSpRows":d.last_rows,"rowsPerSec3nf":number(&m.rows) as f64/seconds,"storedRows":number(&m.rows),"keyExhaustions":number(&m.key_exhaustions)},
          "logs":d.logs,"consumerHealth":d.consumers,"workerHealth":{"active":number(&m.workers_active),"expected":number(&m.workers_expected)},"assignments":d.assignments,"partitionLag":d.lag,"committedOffsets":d.committed_offsets,"errorsByType":d.errors_by_type,"lastError":d.last_error,"ratesWindow":"since process start"})
    }
    fn ready_without_lock(&self, d: &Details) -> bool {
        self.running.load(Ordering::Relaxed)
            && number(&self.metrics.workers_active) == number(&self.metrics.workers_expected)
            && number(&self.metrics.workers_expected) > 0
            && self.sql_ready.load(Ordering::Relaxed)
            && !self.draining.load(Ordering::Relaxed)
            && !d.consumers.is_empty()
            && d.consumers.values().all(|b| *b)
            && d.assignments.values().any(|a| !a.is_empty())
    }
    pub fn prometheus(&self) -> String {
        let m = &self.metrics;
        let mut out = String::new();
        for (name, value) in [
            ("messages_received_total", number(&m.received)),
            ("messages_ignored_total", number(&m.ignored)),
            ("mapping_errors_total", number(&m.errors)),
            ("messages_persisted_total", number(&m.persisted)),
            ("messages_replayed_total", number(&m.replayed)),
            ("rows_stored_total", number(&m.rows)),
            ("sql_batches_total", number(&m.batches)),
            ("sql_errors_total", number(&m.sql_errors)),
            ("sql_latency_microseconds_total", number(&m.sql_micros)),
            ("key_blocks_reserved_total", number(&m.key_blocks)),
            ("key_block_exhaustions_total", number(&m.key_exhaustions)),
            ("flushes_size_total", number(&m.by_size)),
            ("flushes_timer_total", number(&m.by_timer)),
        ] {
            out.push_str(&format!(
                "# TYPE pulsebridge_{name} counter\npulsebridge_{name} {value}\n"
            ));
        }
        out.push_str(&format!(
            "# TYPE pulsebridge_ready gauge\npulsebridge_ready {}\n",
            u8::from(self.ready())
        ));
        for (name, value) in [
            ("raw_queue_depth", number(&m.raw_depth)),
            ("writer_queue_depth", number(&m.batch_depth)),
            ("buffered_rows", number(&m.current_batch_rows)),
            ("sql_last_latency_microseconds", number(&m.last_sql_micros)),
        ] {
            out.push_str(&format!(
                "# TYPE pulsebridge_{name} gauge\npulsebridge_{name} {value}\n"
            ));
        }
        let dynamic = self
            .config()
            .document
            .mappings
            .iter()
            .filter(|m| m.mode == "dynamic")
            .count();
        out.push_str(&format!(
            "# TYPE pulsebridge_dynamic_mappings gauge\npulsebridge_dynamic_mappings {dynamic}\n"
        ));
        let d = self.details.lock().unwrap();
        out.push_str("# TYPE pulsebridge_partition_lag gauge\n");
        for (key, lag) in &d.lag {
            if let Some((topic, partition)) = key.rsplit_once(':') {
                out.push_str(&format!(
                    "pulsebridge_partition_lag{{topic=\"{}\",partition=\"{partition}\"}} {lag}\n",
                    prometheus_label(topic)
                ));
            }
        }
        out.push_str("# TYPE pulsebridge_type_errors_total counter\n");
        for (kind, count) in &d.errors_by_type {
            out.push_str(&format!(
                "pulsebridge_type_errors_total{{type=\"{}\"}} {count}\n",
                prometheus_label(kind)
            ));
        }
        out
    }
}
fn prometheus_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
