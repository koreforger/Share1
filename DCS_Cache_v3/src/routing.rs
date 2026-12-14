use crate::store::{LookupResult, LookupStatus};
use std::collections::BTreeMap;
use std::{
    collections::VecDeque,
    sync::Mutex,
    time::{Duration, Instant},
};

struct PeerHint {
    url: String,
    generations: Preferences,
    observed: BTreeMap<u32, Instant>,
    failed: Option<Instant>,
}
#[derive(Default)]
pub struct PeerDirectory(Mutex<VecDeque<PeerHint>>);
pub struct PeerVisit<'a> {
    directory: &'a PeerDirectory,
    url: &'a str,
    succeeded: bool,
}
impl<'a> PeerVisit<'a> {
    pub fn new(directory: &'a PeerDirectory, url: &'a str) -> Self {
        Self {
            directory,
            url,
            succeeded: false,
        }
    }
    pub fn succeed(&mut self) {
        self.succeeded = true;
    }
}
impl Drop for PeerVisit<'_> {
    fn drop(&mut self) {
        if !self.succeeded {
            self.directory.failed(self.url);
        }
    }
}
impl PeerDirectory {
    pub fn availability(
        &self,
        peers: &[String],
        ttl: Duration,
        cooldown: Duration,
        allowed: impl Fn(u32) -> bool,
    ) -> Vec<serde_json::Value> {
        self.0.lock().unwrap().iter().filter(|entry|peers.contains(&entry.url)).map(|entry|{
            let datasets=entry.generations.iter().filter(|(id,_)|allowed(**id)).map(|(id,generation)|{
                let age=entry.observed.get(id).map(|observed|observed.elapsed());
                serde_json::json!({"dataset_id":id,"active_generation":generation,"observation_age_ms":age.map(|age|age.as_millis().min(u64::MAX as u128)as u64),"hint_fresh":age.is_some_and(|age|age<ttl)})
            }).collect::<Vec<_>>();
            serde_json::json!({"peer":entry.url,"routing_hint":true,"recent_failure":entry.failed.is_some_and(|failed|failed.elapsed()<cooldown),"datasets":datasets})
        }).collect()
    }
    pub fn observe(&self, url: &str, generations: Preferences) {
        if url.len() > 2048 || !validate(&generations) {
            return;
        }
        let mut entries = self.0.lock().unwrap();
        let mut entry = entries
            .iter()
            .position(|entry| entry.url == url)
            .and_then(|index| entries.remove(index))
            .unwrap_or(PeerHint {
                url: url.into(),
                generations: Preferences::new(),
                observed: BTreeMap::new(),
                failed: None,
            });
        for (id, generation) in generations {
            entry.generations.insert(id, generation);
            entry.observed.insert(id, Instant::now());
        }
        entry.failed = None;
        entries.push_back(entry);
        while entries.len() > 32 {
            entries.pop_front();
        }
    }
    pub fn failed(&self, url: &str) {
        if url.len() > 2048 {
            return;
        }
        let mut entries = self.0.lock().unwrap();
        if let Some(entry) = entries.iter_mut().find(|entry| entry.url == url) {
            entry.failed = Some(Instant::now());
        } else {
            entries.push_back(PeerHint {
                url: url.into(),
                generations: Preferences::new(),
                observed: BTreeMap::new(),
                failed: Some(Instant::now()),
            });
            while entries.len() > 32 {
                entries.pop_front();
            }
        }
    }
    pub fn choose(
        &self,
        peers: &[String],
        dataset: u32,
        preferred: u64,
        current: u64,
        ttl: Duration,
        cooldown: Duration,
    ) -> Option<String> {
        let entries = self.0.lock().unwrap();
        let score = |url: &String| match entries.iter().find(|entry| &entry.url == url) {
            Some(entry)
                if entry
                    .failed
                    .is_some_and(|failed| failed.elapsed() < cooldown) =>
            {
                0
            }
            Some(entry)
                if entry
                    .observed
                    .get(&dataset)
                    .is_some_and(|observed| observed.elapsed() < ttl) =>
            {
                match entry.generations.get(&dataset) {
                    Some(generation) if *generation > current && *generation >= preferred => 4,
                    Some(generation) if *generation > current => 3,
                    Some(_) => 1,
                    None => 2,
                }
            }
            _ => 2,
        };
        let mut best = None;
        for peer in peers {
            let rank = score(peer);
            if best.as_ref().is_none_or(|(_, old_rank)| rank > *old_rank) {
                best = Some((peer.clone(), rank));
            }
        }
        best.filter(|(_, rank)| *rank >= 2).map(|(url, _)| url)
    }
}

pub type Preferences = BTreeMap<u32, u64>;
pub fn validate(preferred: &Preferences) -> bool {
    preferred.iter().all(|(id, generation)| {
        crate::contracts::dataset(*id).is_some() && *generation <= i64::MAX as u64
    })
}
pub fn apply_preference(result: &mut LookupResult, preferred: &Preferences) {
    if result.status != LookupStatus::NotAuthorised {
        result.stale |= result.generation < preferred.get(&result.dataset_id).copied().unwrap_or(0);
    }
}
/// Preserve each dataset's last good answer independently. A better payment
/// result must not be discarded merely because that peer has older wealth data.
pub fn merge(
    local: &mut [LookupResult],
    mut candidate: Vec<LookupResult>,
    preferred: &Preferences,
) -> bool {
    if candidate_hints(local, &candidate).is_none() {
        return false;
    }
    let mut changed = false;
    for (old, new) in local.iter_mut().zip(&mut candidate) {
        apply_preference(new, preferred);
        if matches!(
            old.status,
            LookupStatus::NotAuthorised | LookupStatus::InvalidKey
        ) {
            continue;
        }
        let old_valid = matches!(old.status, LookupStatus::Found | LookupStatus::NotFound);
        let new_valid = matches!(new.status, LookupStatus::Found | LookupStatus::NotFound);
        if !new_valid
            || new.generation == 0
            || new.generation > i64::MAX as u64
            || new.generation < old.generation
        {
            continue;
        }
        if new.generation > old.generation
            || !old_valid
            || old.stale && !new.stale
            || old.freshness_unknown && !new.freshness_unknown
        {
            *old = new.clone();
            changed = true;
        }
    }
    changed
}
pub fn candidate_hints(local: &[LookupResult], candidate: &[LookupResult]) -> Option<Preferences> {
    if local.len() != candidate.len() {
        return None;
    }
    let mut generations = Preferences::new();
    let mut hints = Preferences::new();
    for (old, new) in local.iter().zip(candidate) {
        if old.dataset_id != new.dataset_id
            || crate::contracts::dataset(new.dataset_id).is_none()
            || new.generation > i64::MAX as u64
        {
            return None;
        }
        if generations
            .insert(new.dataset_id, new.generation)
            .is_some_and(|generation| generation != new.generation)
        {
            return None;
        }
        if matches!(new.status, LookupStatus::Found | LookupStatus::NotFound) {
            if new.generation == 0
                || new.error.is_some()
                || new.status == LookupStatus::NotFound && new.value.is_some()
            {
                return None;
            }
            hints.insert(new.dataset_id, new.generation);
        }
    }
    Some(hints)
}
#[cfg(test)]
mod tests {
    use super::*;
    fn result(id: u32, generation: u64, status: LookupStatus) -> LookupResult {
        LookupResult {
            dataset_id: id,
            generation,
            status,
            value: None,
            error: None,
            stale: false,
            freshness_unknown: false,
            source_read_unix_ms: None,
            snapshot_created_unix_ms: None,
        }
    }
    #[test]
    fn mixed_peer_generations_merge_without_regression_or_authorization_changes() {
        let mut local = vec![
            result(1, 5, LookupStatus::Found),
            result(3, 1, LookupStatus::NotFound),
            result(2, 0, LookupStatus::NotAuthorised),
        ];
        let peer = vec![
            result(1, 2, LookupStatus::NotFound),
            result(3, 4, LookupStatus::Found),
            result(2, 10, LookupStatus::Found),
        ];
        let preferred = [(1, 5), (3, 6)].into_iter().collect();
        assert!(merge(&mut local, peer, &preferred));
        assert_eq!(local[0].generation, 5);
        assert_eq!(local[0].status, LookupStatus::Found);
        assert_eq!(local[1].generation, 4);
        assert!(local[1].stale);
        assert_eq!(local[2].status, LookupStatus::NotAuthorised);
        let before = local.clone();
        assert!(!merge(
            &mut local,
            vec![result(3, 20, LookupStatus::Found); 3],
            &preferred
        ));
        assert_eq!(local[0].generation, before[0].generation);
        assert!(!validate(&[(4, 1)].into_iter().collect()));
        assert!(!validate(&[(1, u64::MAX)].into_iter().collect()));
    }
    #[test]
    fn peer_hints_rank_per_dataset_and_are_bounded_non_authoritative_hints() {
        let directory = PeerDirectory::default();
        let peers = vec!["leader".to_owned(), "other".to_owned()];
        let ttl = Duration::from_secs(30);
        let cooldown = Duration::from_secs(1);
        directory.observe("leader", [(1, 5), (3, 1)].into_iter().collect());
        directory.observe("other", [(1, 2), (3, 7)].into_iter().collect());
        assert_eq!(
            directory.choose(&peers, 1, 5, 0, ttl, cooldown).as_deref(),
            Some("leader")
        );
        assert_eq!(
            directory.choose(&peers, 3, 7, 0, ttl, cooldown).as_deref(),
            Some("other")
        );
        directory.failed("other");
        assert_eq!(
            directory.choose(&peers, 3, 7, 0, ttl, cooldown).as_deref(),
            Some("leader")
        );
        assert_eq!(
            directory
                .choose(&peers, 3, 7, 0, Duration::ZERO, Duration::ZERO)
                .as_deref(),
            Some("leader")
        );
        for i in 0..100 {
            directory.observe(&format!("peer-{i}"), [(1, 1)].into_iter().collect());
        }
        assert_eq!(directory.0.lock().unwrap().len(), 32);
    }
    #[test]
    fn partial_peer_observation_does_not_freshen_another_dataset_or_expose_denied_metadata() {
        let directory = PeerDirectory::default();
        let peers = vec!["one".to_owned(), "two".to_owned()];
        directory.observe("one", [(1, 5), (3, 7)].into_iter().collect());
        directory.0.lock().unwrap()[0]
            .observed
            .insert(3, Instant::now() - Duration::from_secs(60));
        directory.observe("one", [(1, 6)].into_iter().collect());
        directory.observe("two", [(3, 4)].into_iter().collect());
        assert_eq!(
            directory
                .choose(&peers, 3, 7, 0, Duration::from_secs(30), Duration::ZERO)
                .as_deref(),
            Some("two")
        );
        let snapshot =
            directory.availability(&peers, Duration::from_secs(30), Duration::ZERO, |id| {
                id == 1
            });
        assert!(
            snapshot
                .iter()
                .flat_map(|node| node["datasets"].as_array().unwrap())
                .all(|dataset| dataset["dataset_id"] == 1)
        );
        let mut local = vec![
            result(1, 1, LookupStatus::Found),
            result(1, 1, LookupStatus::Found),
        ];
        assert!(!merge(
            &mut local,
            vec![
                result(1, 4, LookupStatus::Found),
                result(1, 5, LookupStatus::Found)
            ],
            &Preferences::new()
        ));
        assert!(local.iter().all(|row| row.generation == 1));
    }
}
