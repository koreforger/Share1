use crate::mapping::{CompiledMapping, Selector};
use anyhow::{bail, ensure, Context, Result};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Runtime {
    pub consumers: usize,
    pub workers: usize,
    pub raw_channel_cap: usize,
    pub batch_channel_cap: usize,
    pub brokers: String,
    pub topic: String,
    pub consumer_group: String,
    pub min_batch_size: usize,
    pub max_batch_wait_ms: u64,
    pub max_batch_rows: usize,
    pub key_mode: String,
    pub key_block_size: i64,
    pub sql_conn_string: String,
    pub shutdown_timeout_ms: u64,
    pub max_message_bytes: usize,
    #[serde(default = "default_dead_letter_max_file_bytes")]
    pub dead_letter_max_file_bytes: u64,
    #[serde(default)]
    pub kafka_settings: BTreeMap<String, String>,
}
impl Default for Runtime {
    fn default() -> Self {
        Self {
            consumers: 1,
            workers: 4,
            raw_channel_cap: 1024,
            batch_channel_cap: 512,
            brokers: std::env::var("KAFKA_BROKERS").unwrap_or("127.0.0.1:19092".into()),
            topic: std::env::var("KAFKA_TOPIC").unwrap_or("demo.transactions".into()),
            consumer_group: std::env::var("KAFKA_GROUP").unwrap_or("pulsebridge-v1".into()),
            min_batch_size: 100,
            max_batch_wait_ms: 120,
            max_batch_rows: 10000,
            key_mode: "in_memory_block".into(),
            key_block_size: 100000,
            sql_conn_string:
                "Server=localhost,14335;Database=DcsDemo;User Id=sa;TrustServerCertificate=true;"
                    .into(),
            shutdown_timeout_ms: 30000,
            max_message_bytes: 1048576,
            dead_letter_max_file_bytes: default_dead_letter_max_file_bytes(),
            kafka_settings: BTreeMap::new(),
        }
    }
}
fn default_dead_letter_max_file_bytes() -> u64 {
    100 * 1024 * 1024
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Mapping {
    pub id: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub description: String,
    pub mode: String,
    pub do_not_store_path: String,
    pub stored_proc: String,
    pub rules: Rules,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Rules {
    pub entities: Vec<Entity>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Entity {
    pub table: String,
    pub tvp_type: String,
    pub parameter: String,
    pub source: String,
    pub assign_key_as: String,
    #[serde(default)]
    pub parent_key_ref: Option<String>,
    pub columns: BTreeMap<String, String>,
    pub column_types: BTreeMap<String, String>,
    #[serde(default)]
    pub nullable: Vec<String>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Document {
    pub revision: u64,
    pub runtime: Runtime,
    pub mappings: Vec<Mapping>,
}
pub struct Compiled {
    pub document: Document,
    pub mappings: BTreeMap<String, Arc<CompiledMapping>>,
}
pub fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && s.bytes()
            .enumerate()
            .all(|(i, b)| b == b'_' || b.is_ascii_alphabetic() || (i > 0 && b.is_ascii_digit()))
}
pub fn qualified(s: &str) -> bool {
    let parts: Vec<_> = s.split('.').collect();
    parts.len() == 2 && parts.iter().all(|s| identifier(s))
}
pub fn sql_type(s: &str) -> Result<String> {
    let s = s.to_lowercase().replace(' ', "");
    if [
        "bigint",
        "int",
        "bit",
        "date",
        "datetime2",
        "datetimeoffset",
    ]
    .contains(&s.as_str())
    {
        return Ok(s);
    }
    for family in ["nvarchar", "varchar", "decimal", "numeric"] {
        if let Some(args) = s
            .strip_prefix(&format!("{family}("))
            .and_then(|s| s.strip_suffix(')'))
        {
            if family == "nvarchar" || family == "varchar" {
                ensure!(
                    args == "max"
                        || args.parse::<usize>().is_ok_and(
                            |v| v > 0 && v <= if family == "nvarchar" { 4000 } else { 8000 }
                        ),
                    "invalid string length"
                );
            } else {
                let a: Vec<_> = args.split(',').collect();
                ensure!(a.len() == 2, "decimal requires precision,scale");
                let p = a[0].parse::<usize>()?;
                let scale = a[1].parse::<usize>()?;
                ensure!(
                    p > 0 && p <= 38 && scale <= p,
                    "invalid decimal precision/scale"
                );
            }
            return Ok(s);
        }
    }
    bail!("unsupported SQL type {s}")
}
impl Document {
    pub fn compile(&self) -> Result<Compiled> {
        let r = &self.runtime;
        ensure!(
            (1024..=1_099_511_627_776).contains(&r.dead_letter_max_file_bytes),
            "deadLetterMaxFileBytes must be 1024..1099511627776"
        );
        ensure!(
            (1..=16).contains(&r.consumers) && (1..=64).contains(&r.workers),
            "consumers must be 1..16; workers 1..64"
        );
        ensure!(
            (1..=100000).contains(&r.raw_channel_cap)
                && (1..=100000).contains(&r.batch_channel_cap),
            "channel capacities must be 1..100000"
        );
        ensure!(
            (1..=100000).contains(&r.min_batch_size) && (10..=60000).contains(&r.max_batch_wait_ms),
            "invalid batching thresholds"
        );
        ensure!(
            (1..=1000000).contains(&r.max_batch_rows)
                && (1..=100000000).contains(&r.key_block_size),
            "invalid row/block limit"
        );
        ensure!(
            (1000..=300000).contains(&r.shutdown_timeout_ms)
                && (1..=16777216).contains(&r.max_message_bytes),
            "invalid shutdown/message limit"
        );
        ensure!(
            ["in_memory_block", "sql_emergency_block"].contains(&r.key_mode.as_str()),
            "invalid key mode"
        );
        ensure!(
            !r.brokers.is_empty() && !r.topic.is_empty() && !r.consumer_group.is_empty(),
            "Kafka settings must not be empty"
        );
        ensure!(
            r.topic.split(',').all(|t| !t.is_empty()
                && t.len() <= 200
                && t.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))),
            "invalid topic list; each topic must fit the 200-character SQL coordinate columns"
        );
        ensure!(
            !r.kafka_settings.keys().any(|k| [
                "enable.auto.commit",
                "enable.auto.offset.store",
                "group.id",
                "bootstrap.servers",
                "partition.assignment.strategy"
            ]
            .contains(&k.as_str())),
            "Kafka settings cannot override offset safety/group/broker/assignment settings"
        );
        let mut kafka = rdkafka::ClientConfig::new();
        for (key, value) in &r.kafka_settings {
            kafka.set(key, value);
        }
        let native = kafka
            .create_native_config()
            .context("invalid Kafka configuration")?;
        let features = native.get("builtin.features")?;
        if r.kafka_settings
            .get("security.protocol")
            .is_some_and(|p| p.to_uppercase().contains("SSL"))
        {
            ensure!(
                features.split(',').any(|f| f == "ssl"),
                "this binary lacks Kafka TLS; build with --features kafka-tls"
            );
        }
        ensure!(
            !r.sql_conn_string
                .split(';')
                .any(|entry| entry
                    .split_once('=')
                    .is_some_and(|(name, _)| ["password", "pwd"]
                        .contains(&name.trim().to_lowercase().as_str()))),
            "supply SQL_PASSWORD through the environment, not config"
        );
        tiberius::Config::from_ado_string(&r.sql_conn_string)
            .context("invalid SQL connection string")?;
        ensure!(
            !self.mappings.is_empty() && self.mappings.len() <= 1000,
            "configure 1..1000 mappings"
        );
        let mut map = BTreeMap::new();
        let mut ids = BTreeSet::new();
        for m in &self.mappings {
            ensure!(
                identifier(&m.id) && ids.insert(m.id.clone()),
                "mapping id must be a unique identifier"
            );
            ensure!(
                !m.kind.is_empty() && m.kind.len() <= 200,
                "invalid message type"
            );
            ensure!(
                !map.contains_key(&m.kind),
                "duplicate message type {}",
                m.kind
            );
            ensure!(
                ["fixed", "dynamic"].contains(&m.mode.as_str()),
                "mode must be fixed or dynamic"
            );
            ensure!(
                m.mode != "fixed" || has_fixed(&m.kind),
                "no compiled handler for {}",
                m.kind
            );
            if m.mode == "fixed" {
                let canonical = defaults()
                    .mappings
                    .into_iter()
                    .find(|item| item.kind == m.kind)
                    .context("missing fixed mapping")?;
                ensure!(
                    m.rules == canonical.rules,
                    "fixed rules are compiled; select dynamic mode to change extraction or types"
                );
                ensure!(
                    m.do_not_store_path == canonical.do_not_store_path,
                    "fixed flag path is compiled; select dynamic mode to change it"
                );
            }
            ensure!(
                qualified(&m.stored_proc),
                "storedProc must be schema.procedure"
            );
            Selector::compile(&m.do_not_store_path)?;
            map.insert(
                m.kind.clone(),
                Arc::new(
                    CompiledMapping::new(m.clone()).with_context(|| format!("mapping {}", m.id))?,
                ),
            );
        }
        Ok(Compiled {
            document: self.clone(),
            mappings: map,
        })
    }
}
pub fn has_fixed(kind: &str) -> bool {
    ["demo.transaction.v1", "CardTransaction.v2"].contains(&kind)
}
pub fn config_path() -> PathBuf {
    PathBuf::from(std::env::var("CONFIG_DIR").unwrap_or("config".into())).join("service.json")
}
pub fn load_or_create(path: &Path) -> Result<Document> {
    if !path.exists() {
        let doc = defaults();
        doc.compile()?;
        persist(path, &doc)?;
    }
    let doc: Document = serde_json::from_slice(&fs::read(path)?)?;
    doc.compile()?;
    Ok(doc)
}
pub fn persist(path: &Path, doc: &Document) -> Result<()> {
    doc.compile()?;
    let dir = path.parent().context("configuration directory missing")?;
    fs::create_dir_all(dir)?;
    let tmp = path.with_extension("json.tmp");
    let bytes = serde_json::to_vec_pretty(doc)?;
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
    }
    if path.exists() {
        fs::copy(path, path.with_extension("json.bak"))?;
    }
    fs::rename(tmp, path)?;
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}
pub fn defaults() -> Document {
    Document {
        revision: 1,
        runtime: Runtime::default(),
        mappings: serde_json::from_str(include_str!("../config/default-mappings.json"))
            .expect("embedded mappings valid"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dead_letter_limit_defaults_for_old_config_and_is_validated() {
        let mut value = serde_json::to_value(defaults()).unwrap();
        value["runtime"]
            .as_object_mut()
            .unwrap()
            .remove("deadLetterMaxFileBytes");
        let mut doc: Document = serde_json::from_value(value).unwrap();
        assert_eq!(doc.runtime.dead_letter_max_file_bytes, 104857600);
        doc.runtime.dead_letter_max_file_bytes = 0;
        assert!(doc.compile().is_err());
        doc.runtime.dead_letter_max_file_bytes = 1024;
        doc.compile().unwrap();
    }

    #[test]
    fn kafka_certificate_settings_survive_configuration_roundtrip() {
        let mut doc = defaults();
        doc.runtime.kafka_settings = BTreeMap::from([
            ("security.protocol".into(), "SSL".into()),
            ("ssl.ca.location".into(), "/certs/ca.pem".into()),
            (
                "ssl.certificate.location".into(),
                "/certs/client.pem".into(),
            ),
            ("ssl.key.location".into(), "/certs/client.key".into()),
            ("enable.ssl.certificate.verification".into(), "true".into()),
            (
                "ssl.endpoint.identification.algorithm".into(),
                "https".into(),
            ),
        ]);
        let decoded: Document = serde_json::from_slice(&serde_json::to_vec(&doc).unwrap()).unwrap();
        assert_eq!(decoded, doc);
        // Validation checks syntax/capability; files are opened when the client starts.
        if cfg!(feature = "kafka-tls") {
            decoded.compile().unwrap();
        } else {
            assert!(decoded.compile().is_err());
        }
    }

    #[cfg(feature = "kafka-tls")]
    #[test]
    fn tls_build_advertises_native_ssl_support() {
        let native = rdkafka::ClientConfig::new().create_native_config().unwrap();
        assert!(native
            .get("builtin.features")
            .unwrap()
            .split(',')
            .any(|f| f == "ssl"));
    }

    #[test]
    fn kafka_options_cannot_disable_offset_safety() {
        for name in ["enable.auto.commit", "enable.auto.offset.store"] {
            let mut doc = defaults();
            doc.runtime
                .kafka_settings
                .insert(name.into(), "true".into());
            assert!(doc
                .compile()
                .err()
                .unwrap()
                .to_string()
                .contains("offset safety"));
        }
    }

    #[test]
    fn unknown_kafka_option_is_rejected() {
        let mut doc = defaults();
        doc.runtime
            .kafka_settings
            .insert("ssl.nonexistent.option".into(), "true".into());
        assert!(doc.compile().is_err());
    }
}
