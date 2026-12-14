use crate::{
    snapshot::Manifest,
    store::{SourceData, SpatialKey as GeoLocationKey},
};
use futures_util::TryStreamExt;
use serde_json::{Value, json};
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use tokio::net::TcpStream;
use tokio_util::compat::{Compat, TokioAsyncWriteCompatExt};

type Connection = tiberius::Client<Compat<TcpStream>>;
struct LeaseCheck<'a> {
    leader: &'a AtomicBool,
    accepted: bool,
}
impl Drop for LeaseCheck<'_> {
    fn drop(&mut self) {
        if !self.accepted {
            self.leader.store(false, Ordering::Release);
        }
    }
}
mod generated {
    include!(concat!(env!("OUT_DIR"), "/sql_contracts.rs"));
}

// A source or control-schema mismatch is a failed operation, never a worker panic.
// Exclude driver errors here: conversion errors may contain source values.
trait ColumnIndex {
    fn resolve(self, row: &tiberius::Row) -> Option<usize>;
}
impl ColumnIndex for usize {
    fn resolve(self, row: &tiberius::Row) -> Option<usize> {
        (self < row.columns().len()).then_some(self)
    }
}
impl ColumnIndex for &str {
    fn resolve(self, row: &tiberius::Row) -> Option<usize> {
        row.columns()
            .iter()
            .position(|column| column.name() == self)
    }
}
fn column<'a, T: tiberius::FromSql<'a>, I: ColumnIndex>(
    row: &'a tiberius::Row,
    index: I,
) -> Result<Option<T>, String> {
    // Tiberius try_get still unwraps an out-of-range numeric index internally.
    let index = index.resolve(row).ok_or("SQL result schema mismatch")?;
    row.try_get(index)
        .map_err(|_| "SQL result schema mismatch".to_owned())
}
fn required<'a, T: tiberius::FromSql<'a>, I: ColumnIndex>(
    row: &'a tiberius::Row,
    index: I,
) -> Result<T, String> {
    column(row, index)?.ok_or_else(|| "SQL result contains a required null".to_owned())
}
pub struct SqlAuthority {
    policy: crate::policy::RuntimePolicy,
    connection: String,
    pub cluster_name: String,
    pub node: String,
    pub url: String,
    pub incarnation: uuid::Uuid,
    pub epoch: AtomicU64,
    pub is_leader: AtomicBool,
    pub identity: RwLock<String>,
    pub(crate) expected_identity: RwLock<Option<String>>,
    pub leader_url: RwLock<Option<String>>,
    pub latest: RwLock<Option<Manifest>>,
    pub verified_ms: AtomicU64,
    verification: RwLock<Option<std::time::Instant>>,
    pub checkpoint_root: RwLock<Option<std::path::PathBuf>>,
    checkpoint_gate: std::sync::Mutex<()>,
}
impl SqlAuthority {
    pub fn validate_connection(connection: &str) -> Result<(), String> {
        if connection.trim().is_empty() {
            return Err("SQL connection must not be empty".into());
        }
        tiberius::Config::from_ado_string(connection)
            .map(|_| ())
            .map_err(|_| "invalid SQL connection syntax".into())
    }
    pub fn new(connection: String, cluster_name: String, node: String, url: String) -> Arc<Self> {
        Self::new_with_policy(connection, cluster_name, node, url, Default::default())
    }
    pub fn new_with_policy(
        connection: String,
        cluster_name: String,
        node: String,
        url: String,
        policy: crate::policy::RuntimePolicy,
    ) -> Arc<Self> {
        Arc::new(Self {
            policy,
            connection,
            cluster_name,
            node,
            url,
            incarnation: uuid::Uuid::new_v4(),
            epoch: AtomicU64::new(0),
            is_leader: AtomicBool::new(false),
            identity: RwLock::new(String::new()),
            expected_identity: RwLock::new(None),
            leader_url: RwLock::new(None),
            latest: RwLock::new(None),
            verified_ms: AtomicU64::new(0),
            verification: RwLock::new(None),
            checkpoint_root: RwLock::new(None),
            checkpoint_gate: std::sync::Mutex::new(()),
        })
    }
    async fn connect(&self) -> Result<Connection, String> {
        let config = tiberius::Config::from_ado_string(&self.connection)
            .map_err(|_| "invalid SQL configuration")?;
        let tcp = tokio::time::timeout(
            std::time::Duration::from_secs(self.policy.sql_connect_timeout_seconds),
            TcpStream::connect(config.get_addr()),
        )
        .await
        .map_err(|_| "SQL connection timeout")?
        .map_err(|e| e.to_string())?;
        tcp.set_nodelay(true).map_err(|e| e.to_string())?;
        tokio::time::timeout(
            std::time::Duration::from_secs(self.policy.sql_connect_timeout_seconds),
            tiberius::Client::connect(config, tcp.compat_write()),
        )
        .await
        .map_err(|_| "SQL handshake timeout")?
        .map_err(|e| e.to_string())
    }
    pub async fn lease(&self) -> Result<(), String> {
        use sha2::Digest;
        let contract_hash = hex::encode(sha2::Sha256::digest(include_bytes!(
            "../contracts/datasets.json"
        )));
        let verification_clock = std::time::Instant::now();
        let verification_start = crate::snapshot::now_ms();
        // Keep the last proof during renewal so aligned poll/renew intervals
        // cannot starve refresh. SQL fences every mutation/reservation. Failure
        // and cancellation revoke the local hint, including timeout drops.
        let mut check = LeaseCheck {
            leader: &self.is_leader,
            accepted: false,
        };
        let mut sql = self.connect().await?;
        let row = sql
            .query(
                "EXEC dcs.Lease @P1,@P2,@P3,@P4,@P5,@P6",
                &[
                    &self.cluster_name,
                    &self.node,
                    &self.url,
                    &self.incarnation,
                    &self.policy.lease_seconds,
                    &contract_hash,
                ],
            )
            .await
            .map_err(|e| e.to_string())?
            .into_row()
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing lease result")?;
        let identity = required::<&str, _>(&row, "IdentityId")?.to_string();
        if self
            .expected_identity
            .read()
            .unwrap()
            .as_ref()
            .is_some_and(|expected| expected != &identity)
            || {
                let known = self.identity.read().unwrap();
                !known.is_empty() && *known != identity
            }
        {
            return Err("SQL cluster identity differs from known local identity; explicit recovery required".into());
        }
        let epoch = required::<i64, _>(&row, "Epoch")? as u64;
        let leader = required::<bool, _>(&row, "IsLeader")?;
        let latest: Option<Manifest> = column::<&str, _>(&row, "CommittedManifest")?
            .map(serde_json::from_str)
            .transpose()
            .map_err(|_| "invalid committed manifest")?;
        if let Some(manifest) = &latest {
            manifest.validate_authority()?;
            if manifest.cluster_id != identity {
                return Err("committed manifest belongs to another cluster".into());
            }
        }
        self.checkpoint(
            &identity,
            epoch,
            required::<i64, _>(&row, "NextGeneration")? as u64,
        )?;
        *self.identity.write().unwrap() = identity;
        self.epoch.store(epoch, Ordering::Release);
        *self.leader_url.write().unwrap() = column::<&str, _>(&row, "LeaderUrl")?.map(String::from);
        *self.latest.write().unwrap() = latest;
        self.verified_ms
            .store(verification_start, Ordering::Release);
        *self.verification.write().unwrap() = Some(verification_clock);
        self.is_leader.store(leader, Ordering::Release);
        check.accepted = true;
        Ok(())
    }
    pub fn verification_age_ms(&self) -> u64 {
        self.verification
            .read()
            .unwrap()
            .map(|t| t.elapsed().as_millis().min(u64::MAX as u128) as u64)
            .unwrap_or(u64::MAX)
    }
    fn checkpoint(&self, identity: &str, epoch: u64, generation: u64) -> Result<(), String> {
        let _guard = self.checkpoint_gate.lock().unwrap();
        #[derive(serde::Serialize, serde::Deserialize)]
        struct Checkpoint {
            identity: String,
            epoch: u64,
            generation: u64,
        }
        let root = self.checkpoint_root.read().unwrap().clone();
        let Some(root) = root else { return Ok(()) };
        let path = root.join("sql-authority.json");
        if path.exists() {
            let previous: Checkpoint =
                serde_json::from_reader(std::fs::File::open(&path).map_err(|e| e.to_string())?)
                    .map_err(|_| "invalid authority checkpoint; manual recovery required")?;
            if previous.identity != identity
                || previous.epoch > epoch
                || previous.generation > generation
            {
                return Err("SQL authority rewound or cluster identity changed; writes suspended pending coordinated restore recovery".into());
            }
            if previous.epoch == epoch && previous.generation == generation {
                return Ok(());
            }
        }
        crate::snapshot::atomic_json(
            &path,
            &Checkpoint {
                identity: identity.into(),
                epoch,
                generation,
            },
        )
    }
    pub async fn reserve(&self) -> Result<(u64, u64), String> {
        if !self.is_leader.load(Ordering::Acquire) {
            return Err("not current writer".into());
        }
        let epoch = self.epoch.load(Ordering::Acquire) as i64;
        let mut sql = self.connect().await?;
        let row = sql
            .query(
                "EXEC dcs.Reserve @P1,@P2,@P3,@P4",
                &[&self.cluster_name, &self.node, &self.incarnation, &epoch],
            )
            .await
            .map_err(|e| e.to_string())?
            .into_row()
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing reservation")?;
        let generation = required::<i64, _>(&row, "GenerationId")? as u64;
        self.checkpoint(&self.identity.read().unwrap(), epoch as u64, generation)?;
        Ok((generation, epoch as u64))
    }
    pub async fn publish(
        &self,
        manifest: &Manifest,
        generation: u64,
        epoch: u64,
    ) -> Result<(), String> {
        manifest.validate_authority()?;
        let mut delta = manifest.clone();
        delta.snapshots.retain(|m| m.generation == generation);
        if delta.snapshots.is_empty() || delta.snapshots.iter().any(|m| m.epoch != epoch) {
            return Err("publication has no valid replacement generation".into());
        }
        let mut sql = self.connect().await?;
        let payload = serde_json::to_string(&delta).map_err(|e| e.to_string())?;
        let result = async {
            let row = sql
                .query(
                    "EXEC dcs.Publish @P1,@P2,@P3,@P4,@P5,@P6,@Partial=1",
                    &[
                        &self.cluster_name,
                        &self.node,
                        &self.incarnation,
                        &(epoch as i64),
                        &(generation as i64),
                        &payload,
                    ],
                )
                .await
                .map_err(|e| e.to_string())?
                .into_row()
                .await
                .map_err(|e| e.to_string())?
                .ok_or("missing publication result")?;
            let text = required::<&str, _>(&row, "Manifest")?;
            serde_json::from_str::<Manifest>(text)
                .map_err(|_| "invalid publication manifest".to_owned())
        }
        .await;
        let direct = result.is_ok();
        let committed = match result {
            Ok(committed) => committed,
            Err(error) => {
                // Commit may have succeeded before its response was lost. Compare
                // every replacement's immutable metadata against the stored merge.
                let mut verify = self.connect().await.map_err(|_| error.clone())?;
                let row = verify.query("SELECT Manifest FROM dcs.Generations WHERE ClusterId=@P1 AND GenerationId=@P2", &[&self.cluster_name, &(generation as i64)]).await.map_err(|_| error.clone())?.into_row().await.map_err(|_| error.clone())?.ok_or(error.clone())?;
                let text = required::<&str, _>(&row, "Manifest")?;
                serde_json::from_str::<Manifest>(text).map_err(|_| error)?
            }
        };
        committed.validate_authority()?;
        if committed.cluster_id != delta.cluster_id
            || delta
                .snapshots
                .iter()
                .any(|expected| !committed.snapshots.iter().any(|actual| actual == expected))
        {
            return Err("publication result does not match replacements".into());
        }
        let mut latest = self.latest.write().unwrap();
        if latest.as_ref().is_none_or(|old| {
            old.snapshots
                .iter()
                .map(|m| m.generation)
                .max()
                .unwrap_or(0)
                <= generation
        }) {
            *latest = Some(committed);
        }
        if direct {
            self.verified_ms
                .store(crate::snapshot::now_ms(), Ordering::Release);
        }
        Ok(())
    }
    pub(crate) async fn retain_history(
        &self,
        policy: &crate::policy::RetentionPolicy,
        pending: &[u64],
    ) -> Result<Value, String> {
        let mut connection = self.connect().await?;
        let history = policy.history_seconds.map(|n| n as i32);
        let retry = policy.retry_horizon_seconds.map(|n| n as i32);
        let pending =
            serde_json::to_string(pending).map_err(|_| "invalid publication reconciliation")?;
        let row = connection
            .query(
                "EXEC dcs.RetainHistory @P1,@P2,@P3,@P4,@P5,@P6,@P7,@P8,@P9",
                &[
                    &self.cluster_name,
                    &self.node,
                    &self.incarnation,
                    &(self.epoch.load(Ordering::Acquire) as i64),
                    &history,
                    &retry,
                    &(policy.snapshot_generations as i32),
                    &(policy.history_batch_size as i32),
                    &pending,
                ],
            )
            .await
            .map_err(|e| e.to_string())?
            .into_row()
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing retention result")?;
        Ok(
            json!({"operations_removed":required::<i32,_>(&row,"OperationsRemoved")?,"attempts_removed":required::<i32,_>(&row,"AttemptsRemoved")?,"generations_removed":required::<i32,_>(&row,"GenerationsRemoved")?,"reservations_removed":required::<i32,_>(&row,"ReservationsRemoved")?}),
        )
    }
    pub async fn start_refresh_attempt(
        &self,
        generation: u64,
        epoch: u64,
        dataset: Option<u32>,
    ) -> Result<(), String> {
        let mut sql = self.connect().await?;
        let dataset = dataset.map(|v| v as i32);
        sql.execute(
            "EXEC dcs.StartRefreshAttempt @P1,@P2,@P3,@P4,@P5,@P6",
            &[
                &self.cluster_name,
                &self.node,
                &self.incarnation,
                &(epoch as i64),
                &(generation as i64),
                &dataset,
            ],
        )
        .await
        .map_err(|e| e.to_string())?;
        Ok(())
    }
    pub async fn fail_refresh_attempt(&self, generation: u64, epoch: u64) -> Result<(), String> {
        let mut sql = self.connect().await?;
        sql.execute(
            "EXEC dcs.FailRefreshAttempt @P1,@P2,@P3,@P4,@P5",
            &[
                &self.cluster_name,
                &self.node,
                &self.incarnation,
                &(epoch as i64),
                &(generation as i64),
            ],
        )
        .await
        .map_err(|e| e.to_string())?;
        Ok(())
    }
    pub async fn load_source(&self, dataset: Option<u32>) -> Result<SourceData, String> {
        self.load_source_limited(dataset, 2147483648).await
    }
    pub async fn load_source_limited(
        &self,
        dataset: Option<u32>,
        max_build_bytes: usize,
    ) -> Result<SourceData, String> {
        let (mut used, budget) = (0usize, max_build_bytes / 3);
        let source_read_unix_ms = crate::snapshot::now_ms();
        if dataset.is_some_and(|id| crate::contracts::dataset(id).is_none()) {
            return Err("unregistered source dataset".into());
        }
        let mut sql = self.connect().await?;
        sql.simple_query("SET TRANSACTION ISOLATION LEVEL SNAPSHOT; BEGIN TRANSACTION;")
            .await
            .map_err(|e| e.to_string())?
            .into_results()
            .await
            .map_err(|e| e.to_string())?;
        let mut sources = std::collections::BTreeMap::new();
        for descriptor in crate::contracts::DATASETS
            .iter()
            .filter(|d| self.policy.dataset_enabled(d.id) && dataset.is_none_or(|id| id == d.id))
        {
            let dataset_budget = self
                .policy
                .build_memory_bytes(descriptor.id)
                .map(|bytes| used.saturating_add(bytes / 3).min(budget))
                .unwrap_or(budget);
            let source = tokio::time::timeout(
                std::time::Duration::from_secs(self.policy.source_timeout_seconds(descriptor.id)),
                async {
                    let mut query = sql
                        .query(descriptor.source_query, &[])
                        .await
                        .map_err(|e| e.to_string())?;
                    generated::validate_source_columns(
                        descriptor.id,
                        query
                            .columns()
                            .await
                            .map_err(|_| "SQL source metadata failed")?
                            .ok_or("missing SQL source metadata")?,
                    )?;
                    let mut stream = query.into_row_stream();
                    let source = match descriptor.kind {
                        "string_set" => {
                            let mut values = Vec::new();
                            while let Some(row) =
                                stream.try_next().await.map_err(|e| e.to_string())?
                            {
                                let key = crate::string_key::SourceKey::new(
                                    std::str::from_utf8(required::<&[u8], _>(&row, 0)?)
                                        .map_err(|_| "invalid SQL UTF-8 key")?,
                                )?;
                                crate::source::push_budget(
                                    &mut values,
                                    key,
                                    &mut used,
                                    dataset_budget,
                                )?;
                            }
                            crate::store::SourceRows::StringSet(values)
                        }
                        "guid_set" => {
                            let mut values = Vec::new();
                            while let Some(row) =
                                stream.try_next().await.map_err(|e| e.to_string())?
                            {
                                crate::source::push_budget(
                                    &mut values,
                                    required::<uuid::Uuid, _>(&row, 0)?,
                                    &mut used,
                                    dataset_budget,
                                )?;
                            }
                            crate::store::SourceRows::GuidSet(values)
                        }
                        "int64_set" => {
                            let mut values = Vec::new();
                            while let Some(row) =
                                stream.try_next().await.map_err(|e| e.to_string())?
                            {
                                crate::source::push_budget(
                                    &mut values,
                                    required::<i64, _>(&row, 0)?,
                                    &mut used,
                                    dataset_budget,
                                )?;
                            }
                            crate::store::SourceRows::Int64Set(values)
                        }
                        "spatial_set" => {
                            let mut values = Vec::new();
                            while let Some(row) =
                                stream.try_next().await.map_err(|e| e.to_string())?
                            {
                                crate::source::push_budget(
                                    &mut values,
                                    GeoLocationKey {
                                        latitude: required::<f64, _>(&row, 0)?,
                                        longitude: required::<f64, _>(&row, 1)?,
                                        accurate: required::<bool, _>(&row, 2)?,
                                    },
                                    &mut used,
                                    dataset_budget,
                                )?;
                            }
                            crate::store::SourceRows::SpatialSet(values)
                        }
                        "fixed_map" => {
                            let mut values = crate::source_map::FixedMapRows::new(descriptor.id)?;
                            while let Some(row) =
                                stream.try_next().await.map_err(|e| e.to_string())?
                            {
                                let (key, value) = generated::decode_map_row(descriptor.id, &row)?;
                                values.push(key, &value, &mut used, dataset_budget)?;
                            }
                            crate::store::SourceRows::FixedMap(values)
                        }
                        _ => {
                            return Err(
                                "source value binding is not implemented for this contract".into(),
                            );
                        }
                    };
                    drop(stream);
                    Ok::<_, String>(source)
                },
            )
            .await
            .map_err(|_| "SQL dataset source deadline exceeded")??;
            sources.insert(descriptor.id, source);
        }
        sql.simple_query("COMMIT")
            .await
            .map_err(|e| e.to_string())?
            .into_results()
            .await
            .map_err(|e| e.to_string())?;
        Ok(SourceData {
            source_read_unix_ms,
            rows: sources,
        })
    }
    pub async fn apply(
        &self,
        caller: &str,
        key: &str,
        dataset: u32,
        action: &str,
        payload: &Value,
    ) -> Result<Value, String> {
        use sha2::Digest;
        if key.is_empty() || key.len() > 200 {
            return Err("idempotency key must contain 1..200 bytes".into());
        }
        let payload = generated::normalize_mutation(dataset, action, payload)?;
        let fingerprint = hex::encode(sha2::Sha256::digest(
            serde_json::to_vec(&json!({"dataset":dataset,"action":action,"payload":payload}))
                .unwrap(),
        ));
        let data = serde_json::to_string(&payload).unwrap();
        let epoch = self.epoch.load(Ordering::Acquire) as i64;
        let mut sql = self.connect().await?;
        let row = sql
            .query(
                "EXEC dcs.ApplyOperation @P1,@P2,@P3,@P4,@P5,@P6,@P7,@P8,@P9,@P10",
                &[
                    &self.cluster_name,
                    &self.node,
                    &self.incarnation,
                    &epoch,
                    &caller,
                    &key,
                    &fingerprint,
                    &(dataset as i32),
                    &action,
                    &data,
                ],
            )
            .await
            .map_err(|e| e.to_string())?
            .into_row()
            .await
            .map_err(|e| e.to_string())?
            .ok_or("missing operation outcome")?;
        Ok(
            json!({"operation_id":required::<&str,_>(&row,"OperationId")?,"target_revision":required::<i64,_>(&row,"TargetRevision")?,"state":"committed-not-published"}),
        )
    }
    pub async fn operation(
        &self,
        id: uuid::Uuid,
        caller: &str,
        admin: bool,
    ) -> Result<Value, String> {
        let mut sql = self.connect().await?;
        let row=sql.query(&format!("{OPERATION_SELECT} WHERE ClusterId=@P1 AND OperationId=@P2 AND (Caller=@P3 OR @P4=1)"),&[&self.cluster_name,&id,&caller,&admin]).await.map_err(|e|e.to_string())?.into_row().await.map_err(|e|e.to_string())?.ok_or("operation not found")?;
        operation_json(&row)
    }
    pub async fn pending(&self) -> Result<Vec<u32>, String> {
        let mut sql = self.connect().await?;
        let rows=sql.query("SELECT DatasetId FROM dcs.RefreshIntents WHERE ClusterId=@P1 AND RequestedRevision>SatisfiedRevision",&[&self.cluster_name]).await.map_err(|e|e.to_string())?.into_first_result().await.map_err(|e|e.to_string())?;
        rows.iter()
            .map(|r| required::<i32, _>(r, 0).map(|n| n as u32))
            .collect()
    }
    pub async fn operations(&self) -> Result<Vec<Value>, String> {
        let mut sql = self.connect().await?;
        let rows = sql
            .query(
                &format!("{OPERATION_SELECT} WHERE ClusterId=@P1 ORDER BY CreatedUtc DESC"),
                &[&self.cluster_name],
            )
            .await
            .map_err(|e| e.to_string())?
            .into_first_result()
            .await
            .map_err(|e| e.to_string())?;
        rows.iter().map(operation_json).collect()
    }
}

const OPERATION_SELECT: &str = "SELECT TOP(100) CONVERT(nvarchar(36),OperationId) OperationId,DatasetId,Action,Caller,TargetRevision,SatisfiedRevision,Epoch,CONVERT(varchar(33),CreatedUtc,127) CreatedUtc,ActivationGeneration,State,ErrorCode,AttemptGeneration,CONVERT(varchar(33),AttemptStartedUtc,127) AttemptStartedUtc,CONVERT(varchar(33),AttemptCompletedUtc,127) AttemptCompletedUtc FROM dcs.OperationStatus";
fn operation_json(row: &tiberius::Row) -> Result<Value, String> {
    Ok(
        json!({"operation_id":required::<&str,_>(row,"OperationId")?,"dataset_id":required::<i32,_>(row,"DatasetId")?,"action":required::<&str,_>(row,"Action")?,"caller":required::<&str,_>(row,"Caller")?,"target_revision":required::<i64,_>(row,"TargetRevision")?,"satisfied_revision":required::<i64,_>(row,"SatisfiedRevision")?,"activation_generation":column::<i64,_>(row,"ActivationGeneration")?,"state":required::<&str,_>(row,"State")?,"epoch":required::<i64,_>(row,"Epoch")?,"created_utc":required::<&str,_>(row,"CreatedUtc")?,"error_code":column::<&str,_>(row,"ErrorCode")?,"attempt_generation":column::<i64,_>(row,"AttemptGeneration")?,"attempt_started_utc":column::<&str,_>(row,"AttemptStartedUtc")?,"attempt_completed_utc":column::<&str,_>(row,"AttemptCompletedUtc")?}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires isolated SQL runtime/admin fixture for temporary source rows"]
    async fn source_resource_class_bounds_allocation_and_default_class_can_read_same_rows() {
        let admin = SqlAuthority::new(
            std::env::var("DCS_TEST_SQL_ADMIN").expect("isolated fixture admin"),
            "budget-test".into(),
            "admin".into(),
            "http://127.0.0.1:1".into(),
        );
        let mut writer = admin.connect().await.unwrap();
        writer.simple_query("WITH n AS(SELECT TOP(50000) CONVERT(bigint,ROW_NUMBER() OVER(ORDER BY (SELECT NULL))) Id FROM sys.all_objects a CROSS JOIN sys.all_objects b) INSERT dcs.WealthClients(AccountNumber) SELECT Id FROM n WHERE NOT EXISTS(SELECT 1 FROM dcs.WealthClients w WHERE w.AccountNumber=n.Id);").await.unwrap().into_results().await.unwrap();
        let mut policy = crate::policy::RuntimePolicy::default();
        policy.resource_classes.insert(
            "small".into(),
            crate::policy::ResourceClassPolicy {
                max_build_memory_bytes: 1048576,
                max_concurrent_builds: 1,
            },
        );
        policy.dataset_overrides.insert(
            1,
            crate::policy::DatasetRuntimePolicy {
                resource_class: Some("small".into()),
                ..Default::default()
            },
        );
        policy.validate().unwrap();
        let limited = SqlAuthority::new_with_policy(
            std::env::var("DCS_TEST_SQL").unwrap(),
            "budget-test".into(),
            "runtime".into(),
            "http://127.0.0.1:1".into(),
            policy,
        );
        assert!(
            matches!(limited.load_source(Some(1)).await,Err(ref error) if error=="source allocation budget exceeded")
        );
        let normal = SqlAuthority::new(
            std::env::var("DCS_TEST_SQL").unwrap(),
            "budget-test".into(),
            "runtime".into(),
            "http://127.0.0.1:1".into(),
        );
        assert!(normal.load_source(Some(1)).await.unwrap().rows[&1].len() >= 50000);
        writer
            .simple_query("DELETE FROM dcs.WealthClients WHERE AccountNumber BETWEEN 1 AND 50000")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires isolated SQL runtime/admin fixture for a rolled-back schema lock"]
    async fn source_deadline_cancels_schema_blocked_query_and_next_connection_works() {
        let admin = SqlAuthority::new(
            std::env::var("DCS_TEST_SQL_ADMIN").expect("isolated fixture admin"),
            "deadline-test".into(),
            "admin".into(),
            "http://127.0.0.1:1".into(),
        );
        let mut blocker = admin.connect().await.unwrap();
        blocker
            .simple_query(
                "BEGIN TRANSACTION;ALTER TABLE dcs.WealthClients ADD DeadlineFixture int NULL;",
            )
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        let mut policy = crate::policy::RuntimePolicy::default();
        policy.dataset_overrides.insert(
            1,
            crate::policy::DatasetRuntimePolicy {
                source_timeout_seconds: Some(1),
                ..Default::default()
            },
        );
        let runtime = SqlAuthority::new_with_policy(
            std::env::var("DCS_TEST_SQL").expect("restricted fixture runtime"),
            "deadline-test".into(),
            "runtime".into(),
            "http://127.0.0.1:1".into(),
            policy,
        );
        let start = std::time::Instant::now();
        let result = runtime.load_source(Some(1)).await;
        assert!(matches!(result,Err(ref error) if error=="SQL dataset source deadline exceeded"));
        assert!(start.elapsed() < std::time::Duration::from_secs(5));
        blocker
            .simple_query("ROLLBACK")
            .await
            .unwrap()
            .into_results()
            .await
            .unwrap();
        assert!(runtime.load_source(Some(1)).await.is_ok());
    }

    #[test]
    fn mutation_normalization_is_typed_canonical_and_rejects_coercion() {
        let normalize = generated::normalize_mutation;
        for key in [i64::MIN, i64::MAX] {
            let value = json!({"account_number":key});
            assert_eq!(normalize(1, "create", &value).unwrap(), value);
        }
        for invalid in [
            json!({"account_number":"1"}),
            json!({"account_number":1.5}),
            json!({"account_number":18446744073709551615u64}),
            json!({"account_number":1,"ignored":true}),
        ] {
            assert!(normalize(1, "create", &invalid).is_err());
        }
        assert!(normalize(1, "update", &json!({"account_number":1})).is_err());
        assert!(normalize(999, "reload", &json!({})).is_err());
        assert!(normalize(1, "create", &json!([])).is_err());
        assert_eq!(
            normalize(
                2,
                "create",
                &json!({"latitude":90.,"longitude":180.,"accurate":true})
            )
            .unwrap(),
            json!({"latitude":90.,"longitude":0.,"accurate":true})
        );
        let value = json!({"profile":1,"nid":i64::MAX,"exception_code":0,"payments_in_window":12,"session_guid":"00112233-4455-6677-8899-aabbccddeeff"});
        assert!(normalize(3, "create", &json!({"account_number":1,"value":value})).is_ok());
        let mut invalid = value;
        invalid["session_guid"] = json!("00112233-4455-6677-8899-aabbccddeeff-truncated-by-sql");
        assert!(normalize(3, "create", &json!({"account_number":1,"value":invalid})).is_err());
    }

    #[tokio::test]
    #[ignore = "requires isolated Docker SQL Server: scripts/test-sql.ps1"]
    async fn source_metadata_rejects_wrong_or_variable_width_types_before_row_consumption() {
        let authority = SqlAuthority::new(
            std::env::var("DCS_TEST_SQL").expect("DCS_TEST_SQL"),
            "metadata-test".into(),
            "metadata-test".into(),
            "http://127.0.0.1:1".into(),
        );
        let mut sql = authority.connect().await.unwrap();
        for (dataset, query, valid) in [
            (1, "SELECT CAST(42 AS bigint)", true),
            (
                2,
                "SELECT CAST(1 AS float),CAST(2 AS float),CAST(1 AS bit)",
                true,
            ),
            (1, "SELECT CAST(N'wrong-type' AS nvarchar(max))", false),
            (1, "SELECT CAST(42 AS int)", false),
            (1, "SELECT CAST(1 AS bigint),CAST(2 AS bigint)", false),
            (
                2,
                "SELECT CAST(1 AS real),CAST(2 AS float),CAST(1 AS bit)",
                false,
            ),
        ] {
            let mut stream = sql.simple_query(query).await.unwrap();
            let columns = stream.columns().await.unwrap().unwrap();
            assert_eq!(
                generated::validate_source_columns(dataset, columns).is_ok(),
                valid
            );
            // Deliberately no row-stream conversion or row consumption here.
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated Docker SQL Server: scripts/test-sql.ps1"]
    async fn malformed_result_is_redacted_error_and_connection_remains_usable() {
        let authority = SqlAuthority::new(
            std::env::var("DCS_TEST_SQL").expect("DCS_TEST_SQL"),
            "decode-test".into(),
            "decode-test".into(),
            "http://127.0.0.1:1".into(),
        );
        let mut sql = authority.connect().await.unwrap();
        let row = sql
            .simple_query("SELECT CAST(N'private-source-value' AS nvarchar(50)) AS WrongType, CAST(NULL AS bigint) AS NullValue, CAST(42 AS bigint) AS ValidValue")
            .await.unwrap().into_row().await.unwrap().unwrap();
        for result in [
            required::<i64, _>(&row, 0),
            required::<i64, _>(&row, "WrongType"),
            required::<i64, _>(&row, 3),
            required::<i64, _>(&row, usize::MAX),
            required::<i64, _>(&row, "MissingColumn"),
        ] {
            assert_eq!(result.unwrap_err(), "SQL result schema mismatch");
        }
        assert_eq!(
            required::<i64, _>(&row, "NullValue").unwrap_err(),
            "SQL result contains a required null"
        );
        assert_eq!(column::<i64, _>(&row, "NullValue").unwrap(), None);
        assert_eq!(required::<i64, _>(&row, "ValidValue").unwrap(), 42);
        assert_eq!(
            operation_json(&row).unwrap_err(),
            "SQL result schema mismatch"
        );
        let next = sql
            .simple_query("SELECT CAST(7 AS bigint)")
            .await
            .unwrap()
            .into_row()
            .await
            .unwrap()
            .unwrap();
        assert_eq!(required::<i64, _>(&next, 0).unwrap(), 7);
    }
}
