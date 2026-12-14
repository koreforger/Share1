//! One writable segment; only *.closed.* files may be moved/deleted externally.
use crate::state::DeadLetter;
use anyhow::{Context, Result};
use std::{
    collections::VecDeque,
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
};

const ACTIVE: &str = "deadletters.active.jsonl";
static SERIAL: AtomicU64 = AtomicU64::new(0);

pub struct Store {
    directory: PathBuf,
    file: Option<File>,
    size: u64,
    poisoned: bool,
}
impl Store {
    pub fn open(directory: &Path) -> Result<(Self, VecDeque<DeadLetter>)> {
        fs::create_dir_all(directory)?;
        let mut recent = VecDeque::new();
        let legacy = directory.join("deadletters.jsonl");
        if legacy.exists() {
            read_recent(&legacy, &mut recent)?;
            fs::rename(&legacy, closed_name(directory))?;
            sync_directory(directory)?;
        }
        let path = directory.join(ACTIVE);
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .read(true)
            .open(&path)?;
        let mut size = file.metadata()?.len();
        // Keep an interrupted trailing record separate from subsequent appends.
        if size > 0 {
            file.seek(SeekFrom::End(-1))?;
            let mut last = [0];
            file.read_exact(&mut last)?;
            if last[0] != b'\n' {
                file.write_all(b"\n")?;
                file.sync_all()?;
                size += 1;
            }
        }
        read_recent(&path, &mut recent)?;
        sync_directory(directory)?;
        Ok((
            Self {
                directory: directory.to_owned(),
                file: Some(file),
                size,
                poisoned: false,
            },
            recent,
        ))
    }

    pub fn append(&mut self, item: &DeadLetter, max_bytes: u64) -> Result<()> {
        anyhow::ensure!(
            !self.poisoned,
            "dead-letter file write failed; restart to recover the active segment"
        );
        let mut bytes = serde_json::to_vec(item)?;
        bytes.push(b'\n');
        if self.size > 0 && self.size.saturating_add(bytes.len() as u64) > max_bytes {
            self.rotate()?;
        }
        self.ensure_open()?;
        let file = self.file.as_mut().unwrap();
        self.poisoned = true;
        file.write_all(&bytes)?;
        file.sync_all()?;
        self.poisoned = false;
        self.size += bytes.len() as u64;
        // One record is indivisible. An oversized record gets its own closed file.
        if self.size >= max_bytes {
            self.rotate()?;
        }
        Ok(())
    }
    fn ensure_open(&mut self) -> Result<()> {
        if self.file.is_none() {
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .read(true)
                .open(self.directory.join(ACTIVE))?;
            self.size = file.metadata()?.len();
            self.file = Some(file);
        }
        Ok(())
    }
    fn rotate(&mut self) -> Result<()> {
        if let Some(file) = self.file.take() {
            file.sync_all()?;
            drop(file); // Windows must release the handle before rename/move.
        }
        fs::rename(self.directory.join(ACTIVE), closed_name(&self.directory))
            .context("cannot close dead-letter segment")?;
        self.size = 0;
        self.ensure_open()?;
        sync_directory(&self.directory)?;
        Ok(())
    }
}
fn closed_name(directory: &Path) -> PathBuf {
    loop {
        let name = directory.join(format!(
            "deadletters.closed.{}.{}.jsonl",
            chrono::Utc::now().timestamp_nanos_opt().unwrap_or_default(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        if !name.exists() {
            return name;
        }
    }
}
fn sync_directory(directory: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(directory)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = directory;
    Ok(())
}
fn read_recent(path: &Path, recent: &mut VecDeque<DeadLetter>) -> Result<()> {
    // Stream the active segment, retaining at most 200 records. Never scan archives.
    for line in BufReader::new(File::open(path)?).lines() {
        if let Ok(item) = serde_json::from_str::<DeadLetter>(&line?) {
            recent.push_back(item);
            if recent.len() > 200 {
                recent.pop_front();
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    struct TestDir(PathBuf);
    impl TestDir {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!(
                "pulsebridge-dlq-{}-{}",
                std::process::id(),
                SERIAL.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&p).unwrap();
            Self(p)
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn record(id: u64) -> DeadLetter {
        DeadLetter {
            id,
            ts: "now".into(),
            topic: "test".into(),
            partition: 0,
            offset: id as i64,
            error: "bad record".into(),
            payload: vec![b'x'; 20],
        }
    }
    fn closed(dir: &Path) -> Vec<PathBuf> {
        fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("deadletters.closed.")
            })
            .collect()
    }
    #[test]
    fn rotates_before_limit_and_closed_files_can_be_moved() {
        let dir = TestDir::new();
        let archive = TestDir::new();
        let (mut store, _) = Store::open(&dir.0).unwrap();
        let size = serde_json::to_vec(&record(1)).unwrap().len() as u64 + 1;
        store.append(&record(1), size + 10).unwrap();
        store.append(&record(2), size + 10).unwrap();
        let files = closed(&dir.0);
        assert_eq!(files.len(), 1);
        assert!(files[0].metadata().unwrap().len() <= size + 10);
        fs::rename(&files[0], archive.0.join("moved.jsonl")).unwrap();
        store.append(&record(3), size + 10).unwrap();
        drop(store);
        let (_, recent) = Store::open(&dir.0).unwrap();
        assert_eq!(recent.back().unwrap().id, 3);
    }
    #[test]
    fn exact_limit_and_oversized_records_close_immediately() {
        let dir = TestDir::new();
        let (mut store, _) = Store::open(&dir.0).unwrap();
        let size = serde_json::to_vec(&record(1)).unwrap().len() as u64 + 1;
        store.append(&record(1), size).unwrap();
        assert_eq!(closed(&dir.0).len(), 1);
        assert_eq!(dir.0.join(ACTIVE).metadata().unwrap().len(), 0);
        store.append(&record(2), 1).unwrap();
        assert_eq!(closed(&dir.0).len(), 2);
    }
    #[test]
    fn migrates_legacy_and_recovers_partial_line_without_loading_archives() {
        let dir = TestDir::new();
        fs::write(
            dir.0.join("deadletters.jsonl"),
            format!("{}\n", serde_json::to_string(&record(1)).unwrap()),
        )
        .unwrap();
        fs::write(dir.0.join(ACTIVE), b"{interrupted").unwrap();
        let (mut store, recent) = Store::open(&dir.0).unwrap();
        assert_eq!(recent.len(), 1);
        assert!(!dir.0.join("deadletters.jsonl").exists());
        store.append(&record(2), 10000).unwrap();
        drop(store);
        let (_, recent) = Store::open(&dir.0).unwrap();
        assert_eq!(recent.len(), 1);
        assert_eq!(recent[0].id, 2);
    }
    #[test]
    fn active_recovery_window_is_bounded() {
        let dir = TestDir::new();
        let (mut store, _) = Store::open(&dir.0).unwrap();
        for id in 1..=210 {
            store.append(&record(id), 1_000_000).unwrap();
        }
        drop(store);
        let (_, recent) = Store::open(&dir.0).unwrap();
        assert_eq!(recent.len(), 200);
        assert_eq!(recent[0].id, 11);
    }

    #[test]
    fn failed_write_blocks_further_appends_until_recovery() {
        let dir = TestDir::new();
        let (mut store, _) = Store::open(&dir.0).unwrap();
        store.file = Some(File::open(dir.0.join(ACTIVE)).unwrap());
        assert!(store.append(&record(1), 10000).is_err());
        assert!(store
            .append(&record(2), 10000)
            .unwrap_err()
            .to_string()
            .contains("restart"));
        drop(store);
        let (mut recovered, _) = Store::open(&dir.0).unwrap();
        recovered.append(&record(3), 10000).unwrap();
    }
}
