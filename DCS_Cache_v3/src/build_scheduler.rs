//! Bounded admission ownership shared by async extraction and blocking workers.
//! Bytes are conservative build-budget reservations, not measured process RAM.
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct State {
    active: usize,
    reserved_bytes: usize,
    datasets: BTreeSet<u32>,
    started: std::collections::BTreeMap<u32, std::time::Instant>,
    pending_publications: BTreeSet<u64>,
    highest_registered_generation: u64,
    classes: std::collections::BTreeMap<String, usize>,
}
pub(crate) struct BuildScheduler {
    limit: usize,
    memory_bytes: usize,
    state: Mutex<State>,
    publication_changed: tokio::sync::Notify,
}
pub(crate) struct BuildPermit {
    scheduler: Arc<BuildScheduler>,
    datasets: Vec<u32>,
    reserved_bytes: usize,
    publication: Option<PublicationTicket>,
    classes: Vec<String>,
    files: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
}
struct PublicationTicket {
    scheduler: Arc<BuildScheduler>,
    generation: u64,
}
impl BuildScheduler {
    pub(crate) fn new(limit: usize, memory_bytes: usize) -> Result<Arc<Self>, String> {
        if !(1..=32).contains(&limit) || memory_bytes == 0 {
            return Err("invalid build admission limits".into());
        }
        Ok(Arc::new(Self {
            limit,
            memory_bytes,
            state: Mutex::new(State::default()),
            publication_changed: tokio::sync::Notify::new(),
        }))
    }
    #[cfg(test)]
    pub(crate) fn try_acquire(
        self: &Arc<Self>,
        datasets: Vec<u32>,
        reserved_bytes: usize,
    ) -> Result<BuildPermit, String> {
        self.try_acquire_classes(datasets, reserved_bytes, vec![])
    }
    pub(crate) fn try_acquire_classes(
        self: &Arc<Self>,
        datasets: Vec<u32>,
        reserved_bytes: usize,
        classes: Vec<(String, usize)>,
    ) -> Result<BuildPermit, String> {
        if datasets.is_empty()
            || datasets.len() > crate::contracts::DATASET_COUNT
            || datasets
                .iter()
                .any(|id| crate::contracts::dataset(*id).is_none())
            || datasets.iter().collect::<BTreeSet<_>>().len() != datasets.len()
            || reserved_bytes == 0
            || reserved_bytes > self.memory_bytes
        {
            return Err("invalid build resource reservation".into());
        }
        let mut state = self.state.lock().unwrap();
        if classes.iter().any(|(name, limit)| {
            *limit == 0 || state.classes.get(name).copied().unwrap_or(0) >= *limit
        }) {
            return Err("build resource class capacity exhausted".into());
        }
        if datasets.iter().any(|id| state.datasets.contains(id)) {
            return Err("dataset build already running".into());
        }
        if state.active >= self.limit {
            return Err("build capacity exhausted".into());
        }
        if reserved_bytes > self.memory_bytes - state.reserved_bytes {
            return Err("build memory budget exhausted".into());
        }
        state.active += 1;
        state.reserved_bytes += reserved_bytes;
        state.datasets.extend(datasets.iter().copied());
        let started = std::time::Instant::now();
        for id in &datasets {
            state.started.insert(*id, started);
        }
        for (name, _) in &classes {
            *state.classes.entry(name.clone()).or_default() += 1;
        }
        Ok(BuildPermit {
            scheduler: self.clone(),
            datasets,
            reserved_bytes,
            publication: None,
            classes: classes.into_iter().map(|(name, _)| name).collect(),
            files: None,
        })
    }
    pub(crate) fn usage(&self) -> (usize, usize) {
        let state = self.state.lock().unwrap();
        (state.active, state.reserved_bytes)
    }
    pub(crate) fn diagnostics(&self) -> serde_json::Value {
        let state = self.state.lock().unwrap();
        let oldest = state
            .started
            .values()
            .map(|start| start.elapsed().as_millis())
            .max()
            .unwrap_or(0);
        serde_json::json!({"active_builds":state.active,"reserved_build_bytes":state.reserved_bytes,"active_datasets":state.datasets,"active_classes":state.classes,"oldest_active_build_ms":oldest})
    }
}
impl BuildPermit {
    pub(crate) fn protect_files(&mut self, guard: tokio::sync::OwnedRwLockReadGuard<()>) {
        self.files = Some(guard);
    }
    // Caller serializes SQL reservation plus registration. Later completed builds
    // must not overtake an earlier reservation and make its publication stale.
    pub(crate) fn register_publication(&mut self, generation: u64) -> Result<(), String> {
        let mut state = self.scheduler.state.lock().unwrap();
        if self.publication.is_some()
            || generation == 0
            || generation <= state.highest_registered_generation
        {
            return Err("publication reservation is not increasing".into());
        }
        state.highest_registered_generation = generation;
        state.pending_publications.insert(generation);
        self.publication = Some(PublicationTicket {
            scheduler: self.scheduler.clone(),
            generation,
        });
        Ok(())
    }
    pub(crate) async fn wait_publication(&self) {
        let Some(ticket) = &self.publication else {
            return;
        };
        loop {
            let changed = self.scheduler.publication_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self
                .scheduler
                .state
                .lock()
                .unwrap()
                .pending_publications
                .first()
                == Some(&ticket.generation)
            {
                return;
            }
            changed.await;
        }
    }
}
impl Drop for PublicationTicket {
    fn drop(&mut self) {
        self.scheduler
            .state
            .lock()
            .unwrap()
            .pending_publications
            .remove(&self.generation);
        self.scheduler.publication_changed.notify_waiters();
    }
}
impl Drop for BuildPermit {
    fn drop(&mut self) {
        let mut state = self.scheduler.state.lock().unwrap();
        state.active -= 1;
        state.reserved_bytes -= self.reserved_bytes;
        for id in &self.datasets {
            state.datasets.remove(id);
            state.started.remove(id);
        }
        for name in &self.classes {
            *state.classes.get_mut(name).unwrap() -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn resource_class_exclusion_releases_capacity_and_failed_admission_is_atomic() {
        let scheduler = BuildScheduler::new(3, 100).unwrap();
        let first = scheduler
            .try_acquire_classes(vec![1], 30, vec![("bulk".into(), 1)])
            .unwrap();
        assert!(
            scheduler
                .try_acquire_classes(vec![2], 30, vec![("bulk".into(), 1)])
                .is_err()
        );
        assert_eq!(scheduler.usage(), (1, 30));
        let second = scheduler
            .try_acquire_classes(vec![2], 30, vec![("small".into(), 2)])
            .unwrap();
        assert_eq!(scheduler.usage(), (2, 60));
        drop(first);
        let third = scheduler
            .try_acquire_classes(vec![3], 30, vec![("bulk".into(), 1)])
            .unwrap();
        drop(second);
        drop(third);
        assert_eq!(scheduler.usage(), (0, 0));
        assert!(
            scheduler
                .state
                .lock()
                .unwrap()
                .classes
                .values()
                .all(|n| *n == 0)
        );
    }
    #[tokio::test]
    async fn publication_waits_for_earlier_build_and_cancelled_reservations_leave_safe_holes() {
        use futures_util::FutureExt;
        let scheduler = BuildScheduler::new(3, 100).unwrap();
        let mut first = scheduler.try_acquire(vec![1], 30).unwrap();
        let mut second = scheduler.try_acquire(vec![2], 30).unwrap();
        first.register_publication(10).unwrap();
        second.register_publication(12).unwrap();
        assert!(second.register_publication(13).is_err());
        assert!(first.wait_publication().now_or_never().is_some());
        let mut waiting = Box::pin(second.wait_publication());
        assert!(waiting.as_mut().now_or_never().is_none());
        drop(first); // Failed or cancelled build10 never publishes.
        tokio::time::timeout(std::time::Duration::from_secs(1), waiting.as_mut())
            .await
            .unwrap();
        drop(waiting);
        let mut third = scheduler.try_acquire(vec![3], 30).unwrap();
        assert!(third.register_publication(11).is_err());
        third.register_publication(14).unwrap();
        assert!(third.wait_publication().now_or_never().is_none());
        drop(second);
        tokio::time::timeout(std::time::Duration::from_secs(1), third.wait_publication())
            .await
            .unwrap();
        drop(third);
        assert!(
            scheduler
                .state
                .lock()
                .unwrap()
                .pending_publications
                .is_empty()
        );
        assert_eq!(scheduler.usage(), (0, 0));
    }
    #[test]
    fn independent_datasets_share_capacity_without_overcommitting_or_overlapping() {
        let scheduler = BuildScheduler::new(3, 100).unwrap();
        let first = scheduler.try_acquire(vec![1], 60).unwrap();
        assert!(scheduler.try_acquire(vec![1], 1).is_err());
        assert!(scheduler.try_acquire(vec![2], 41).is_err());
        let second = scheduler.try_acquire(vec![2], 40).unwrap();
        assert_eq!(scheduler.usage(), (2, 100));
        assert!(scheduler.try_acquire(vec![3], 1).is_err());
        drop(first);
        let third = scheduler.try_acquire(vec![3], 60).unwrap();
        assert_eq!(scheduler.usage(), (2, 100));
        drop(second);
        drop(third);
        assert_eq!(scheduler.usage(), (0, 0));
        let all = scheduler.try_acquire(vec![1, 2, 3], 100).unwrap();
        assert!(scheduler.try_acquire(vec![2], 1).is_err());
        drop(all);
        assert_eq!(scheduler.usage(), (0, 0));
    }
    #[test]
    fn build_age_tracks_actual_permit_lifetime_and_resets_after_release() {
        let scheduler = BuildScheduler::new(2, 100).unwrap();
        assert_eq!(scheduler.diagnostics()["oldest_active_build_ms"], 0);
        let first = scheduler.try_acquire(vec![1], 20).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(10));
        let before = scheduler.diagnostics()["oldest_active_build_ms"]
            .as_u64()
            .unwrap();
        assert!(before >= 10);
        let second = scheduler.try_acquire(vec![2], 20).unwrap();
        assert!(
            scheduler.diagnostics()["oldest_active_build_ms"]
                .as_u64()
                .unwrap()
                >= before
        );
        drop(second);
        drop(first);
        assert_eq!(scheduler.diagnostics()["oldest_active_build_ms"], 0);
    }
    #[test]
    fn invalid_or_rejected_admission_leaves_no_partial_reservation() {
        assert!(BuildScheduler::new(0, 100).is_err());
        let scheduler = BuildScheduler::new(1, 100).unwrap();
        for ids in [vec![], vec![1, 1], vec![u32::MAX]] {
            assert!(scheduler.try_acquire(ids, 10).is_err());
        }
        assert!(scheduler.try_acquire(vec![1], 101).is_err());
        assert_eq!(scheduler.usage(), (0, 0));
        let first = scheduler.try_acquire(vec![1], 1).unwrap();
        assert!(scheduler.try_acquire(vec![2], 1).is_err());
        assert_eq!(scheduler.usage(), (1, 1));
        drop(first);
        assert!(scheduler.try_acquire(vec![2], 100).is_ok());
        assert_eq!(scheduler.usage(), (0, 0));
    }
}
