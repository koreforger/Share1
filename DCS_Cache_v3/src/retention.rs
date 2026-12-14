use super::*;

impl Runtime {
    pub(super) fn pending_publications(&self) -> Result<Vec<Manifest>, String> {
        let path = self.root().join("pending-publications.json");
        match File::open(path) {
            Ok(file) => {
                let entries: Vec<Manifest> =
                    serde_json::from_reader(file).map_err(|_| "invalid publication journal")?;
                if entries.len() > 1024 {
                    return Err("invalid publication journal".into());
                }
                let mut generations = std::collections::BTreeSet::new();
                for manifest in &entries {
                    manifest.validate_authority()?;
                    let generation = manifest.snapshots[0].generation;
                    if !generations.insert(generation)
                        || manifest
                            .snapshots
                            .iter()
                            .any(|m| m.generation != generation)
                    {
                        return Err("invalid publication journal".into());
                    }
                }
                Ok(entries)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(vec![]),
            Err(_) => Err("publication journal unavailable".into()),
        }
    }
    pub(super) fn record_pending_publication(
        &self,
        manifest: &Manifest,
        generation: u64,
    ) -> Result<(), String> {
        let mut entries = self.pending_publications()?;
        if entries.len() >= 1024 {
            return Err("publication reconciliation journal is full".into());
        }
        let mut delta = manifest.clone();
        delta.snapshots.retain(|m| m.generation == generation);
        entries.push(delta);
        snapshot::atomic_json(&self.root().join("pending-publications.json"), &entries)
    }
    pub(super) fn clear_pending_publications(&self, generations: &[u64]) -> Result<(), String> {
        let mut entries = self.pending_publications()?;
        entries.retain(|m| {
            !m.snapshots
                .iter()
                .all(|s| generations.contains(&s.generation))
        });
        snapshot::atomic_json(&self.root().join("pending-publications.json"), &entries)
    }
    pub(super) fn keep_generation_count(&self, keep: &mut std::collections::HashSet<String>) {
        let mut groups = std::collections::BTreeMap::<
            (u32, u32),
            std::collections::BTreeMap<u64, Vec<String>>,
        >::new();
        if let Ok(entries) = fs::read_dir(self.root()) {
            for entry in entries.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if !name.ends_with(".snapshot") {
                    continue;
                }
                let mut parts = name.splitn(3, '-');
                if let (Some(id), Some(generation)) = (
                    parts.next().and_then(|s| s.parse::<u32>().ok()),
                    parts.next().and_then(|s| s.parse::<u64>().ok()),
                ) && crate::contracts::dataset(id).is_some()
                {
                    use std::io::Read;
                    let mut header = [0_u8; 20];
                    let Ok(mut file) = File::open(entry.path()) else {
                        continue;
                    };
                    if file.read_exact(&mut header).is_err()
                        || &header[..8] != b"MMCACHE\0"
                        || u32::from_le_bytes(header[12..16].try_into().unwrap()) != id
                    {
                        continue;
                    }
                    let version = u32::from_le_bytes(header[16..20].try_into().unwrap());
                    if crate::contracts::decoder(id, version).is_none() {
                        continue;
                    }
                    groups
                        .entry((id, version))
                        .or_default()
                        .entry(generation)
                        .or_default()
                        .push(name);
                }
            }
        }
        for group in groups.into_values() {
            for names in group
                .into_iter()
                .rev()
                .take(self.options.policy.retention.snapshot_generations)
                .map(|(_, names)| names)
            {
                keep.extend(names);
            }
        }
    }
    fn prune_local_history(&self, now: u64) -> Result<usize, String> {
        let Some(seconds) = self.options.policy.retention.history_seconds else {
            return Ok(0);
        };
        let _operations = self.local_ops_lock.lock().unwrap();
        let path = self.root().join("operations.json");
        let file = match File::open(&path) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(_) => return Err("operation history unavailable".into()),
        };
        let mut records: Vec<Value> = serde_json::from_reader(file)
            .map_err(|_| "invalid operation history; pruning refused")?;
        let before = records.len();
        let cutoff = now.saturating_sub(seconds * 1000);
        let mut removed = 0;
        records.retain(|o| {
            let expired = o["state"] == "active"
                && o["attempt_completed_unix_ms"]
                    .as_u64()
                    .is_some_and(|t| t < cutoff);
            if expired && removed < self.options.policy.retention.history_batch_size {
                removed += 1;
                false
            } else {
                true
            }
        });
        if records.len() != before {
            snapshot::atomic_json(&path, &records)?;
        }
        Ok(removed)
    }
    pub(crate) async fn retention_cycle(&self) -> Result<Value, String> {
        let Ok(_files) = self.maintenance_gate.clone().try_write_owned() else {
            return Ok(json!({"state":"deferred","reason":"build_or_download_active"}));
        };
        let _publication = self.publication_gate.lock().await;
        self.pending_publications()?;
        let mut sql_result = Value::Null;
        if let Some(sql) = &self.options.sql
            && sql.is_leader.load(Ordering::Acquire)
        {
            let pending = self.pending_publications()?;
            let generations: Vec<u64> = pending
                .iter()
                .flat_map(|m| m.snapshots.iter().map(|s| s.generation))
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .collect();
            sql_result = tokio::time::timeout(
                Duration::from_secs(self.options.policy.lease_check_timeout_seconds),
                sql.retain_history(&self.options.policy.retention, &generations),
            )
            .await
            .map_err(|_| "SQL retention deadline exceeded")??;
            self.clear_pending_publications(&generations)?;
        }
        let local_removed = if self.options.sql.is_none() {
            self.prune_local_history(snapshot::now_ms())?
        } else {
            0
        };
        if let Some(current) = self.active_current() {
            self.cleanup_locked(&current);
        }
        Ok(
            json!({"state":"complete","utc_unix_ms":snapshot::now_ms(),"local_history_removed":local_removed,"sql":sql_result,"history_expiry_enabled":self.options.policy.retention.history_seconds.is_some()}),
        )
    }
    pub(super) fn start_maintenance_worker(self: &Arc<Self>) {
        if self.maintenance_worker_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let weak = Arc::downgrade(self);
        let seconds = self.options.policy.retention.cleanup_interval_seconds;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(seconds));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(runtime) = weak.upgrade() else {
                    break;
                };
                let status=runtime.retention_cycle().await.unwrap_or_else(|_|json!({"state":"failed","error_code":"retention_failed","utc_unix_ms":snapshot::now_ms()}));
                *runtime.retention_status.write().unwrap() = status;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn state(expiry: bool) -> AppState {
        let mut state =
            AppState::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("data"), None).unwrap();
        let runtime = Arc::get_mut(&mut state.runtime).unwrap();
        runtime.options.retention_seconds = 0;
        runtime.options.policy.retention.cleanup_interval_seconds = 1;
        if expiry {
            runtime.options.policy.retention.history_seconds = Some(3600);
            runtime.options.policy.retention.retry_horizon_seconds = Some(3600);
        }
        state
    }
    #[tokio::test]
    async fn history_is_opt_in_completion_based_bounded_and_corruption_fails_closed() {
        let mut state = state(false);
        let path = state.runtime.root().join("operations.json");
        let rows = json!([
            {"state":"active","attempt_completed_unix_ms":1},
            {"state":"active","attempt_completed_unix_ms":2},
            {"state":"active","attempt_completed_unix_ms":snapshot::now_ms()},
            {"state":"pending","attempt_completed_unix_ms":1},
            {"state":"failed-retrying","attempt_completed_unix_ms":1}
        ]);
        snapshot::atomic_json(&path, &rows).unwrap();
        assert_eq!(
            state
                .runtime
                .prune_local_history(snapshot::now_ms())
                .unwrap(),
            0
        );
        let runtime = Arc::get_mut(&mut state.runtime).unwrap();
        runtime.options.policy.retention.history_seconds = Some(3600);
        runtime.options.policy.retention.retry_horizon_seconds = Some(3600);
        runtime.options.policy.retention.history_batch_size = 1;
        assert_eq!(
            state
                .runtime
                .prune_local_history(snapshot::now_ms())
                .unwrap(),
            1
        );
        assert_eq!(
            state
                .runtime
                .prune_local_history(snapshot::now_ms())
                .unwrap(),
            1
        );
        assert_eq!(
            state
                .runtime
                .prune_local_history(snapshot::now_ms())
                .unwrap(),
            0
        );
        let retained: Vec<Value> = serde_json::from_reader(File::open(&path).unwrap()).unwrap();
        assert_eq!(retained.len(), 3);
        fs::write(&path, "corrupt").unwrap();
        assert!(
            state
                .runtime
                .prune_local_history(snapshot::now_ms())
                .is_err()
        );
        assert_eq!(fs::read_to_string(path).unwrap(), "corrupt");
    }
    #[tokio::test]
    async fn cleanup_runs_without_rebuild_and_corrupt_pending_journal_prevents_deletion() {
        let state = state(false);
        let orphan = state.runtime.root().join("abandoned.snapshot.partial-test");
        fs::write(&orphan, b"partial").unwrap();
        let journal = state.runtime.root().join("pending-publications.json");
        fs::write(&journal, b"corrupt").unwrap();
        state.runtime.cleanup(&state.current());
        assert!(orphan.exists());
        fs::write(&journal, b"[]").unwrap();
        state.start_workers();
        tokio::time::timeout(Duration::from_secs(5), async {
            while orphan.exists() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            state
                .runtime
                .telemetry
                .build_success
                .load(Ordering::Relaxed),
            0
        );
        for meta in &state.current().manifest.snapshots {
            assert!(state.runtime.root().join(&meta.file).exists());
        }
    }
    #[test]
    fn unsafe_history_expiry_and_snapshot_counts_are_refused() {
        for retention in [
            json!({"history_seconds":3600}),
            json!({"history_seconds":3600,"retry_horizon_seconds":7200}),
            json!({"snapshot_generations":1}),
            json!({"cleanup_interval_seconds":0}),
        ] {
            let policy: crate::policy::RuntimePolicy =
                serde_json::from_value(json!({"retention":retention})).unwrap();
            assert!(policy.validate().is_err());
        }
    }
}
