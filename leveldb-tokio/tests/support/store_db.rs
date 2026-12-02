//! Fixture for the `store_db_test_*` files, the counterpart of the C++ `DBTest` fixture: a store
//! on a shared in-memory storage wrapped in a [`SpecialIo`], reopenable with changed options.

#![allow(dead_code)]

use leveldb_tokio::Property;
use std::sync::Arc;

use leveldb_tokio::files::{FileId, MemFiles};
use leveldb_tokio::{Cursor, Db, Entry, ErrorKind, Options, Result};

use crate::support::special_io::{Faults, SpecialIo};

pub const LEVELS: usize = 7;

pub struct Rnd(u64);

impl Rnd {
    pub fn new(seed: u64) -> Rnd {
        Rnd(seed
            .wrapping_mul(2_862_933_555_777_941_757)
            .wrapping_add(3_037_000_493))
    }

    fn byte(&mut self) -> u8 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        u8::try_from((self.0 >> 33) & 0xff).unwrap()
    }

    pub fn string(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.byte()).collect()
    }
}

pub fn dkey(i: usize) -> Vec<u8> {
    format!("key{i:06}").into_bytes()
}

pub fn default_opts() -> Options {
    Options::default().create_if_missing(true)
}

pub fn status_of(entry: Option<&Entry>) -> String {
    match entry {
        Some((k, v)) => format!(
            "{}->{}",
            String::from_utf8_lossy(k),
            String::from_utf8_lossy(v)
        ),
        None => "(invalid)".to_string(),
    }
}

/// A `Cursor` that remembers the entry it last moved to.
pub struct Iter {
    iter: Cursor,
    current: Option<Entry>,
}

impl Iter {
    pub fn new(iter: Cursor) -> Iter {
        Iter {
            iter,
            current: None,
        }
    }

    pub async fn seek_to_first(&mut self) {
        self.current = self.iter.seek_to_first().await.unwrap();
    }

    pub async fn seek_to_last(&mut self) {
        self.current = self.iter.seek_to_last().await.unwrap();
    }

    pub async fn seek(&mut self, key: &[u8]) {
        self.current = self.iter.seek(key).await.unwrap();
    }

    pub async fn next(&mut self) {
        self.current = self.iter.advance().await.unwrap();
    }

    pub async fn prev(&mut self) {
        self.current = self.iter.retreat().await.unwrap();
    }

    pub fn valid(&self) -> bool {
        self.current.is_some()
    }

    pub fn current(&self) -> Option<&Entry> {
        self.current.as_ref()
    }

    pub fn status(&self) -> String {
        status_of(self.current.as_ref())
    }
}

pub struct Harness {
    pub io: MemFiles,
    pub faults: Arc<Faults>,
    pub store: Option<Db>,
    pub opts: Options,
}

impl Harness {
    pub async fn new() -> Harness {
        Harness::with_opts(|o| o).await
    }

    pub async fn with_opts<F: FnOnce(Options) -> Options>(f: F) -> Harness {
        let io = MemFiles::new();
        let (special, faults) = SpecialIo::new(io.clone());
        let opts = f(default_opts());
        let store = Db::open_with(special, opts.clone()).await.unwrap();
        Harness {
            io,
            faults,
            store: Some(store),
            opts,
        }
    }

    pub fn store(&self) -> &Db {
        self.store.as_ref().unwrap()
    }

    pub async fn put(&self, k: &[u8], v: &[u8]) {
        self.store().put(k, v).await.unwrap();
    }

    pub async fn delete(&self, k: &[u8]) {
        self.store().delete(k).await.unwrap();
    }

    /// Get returning the sentinel "`NOT_FOUND`" when absent, like the C++ `Get()`.
    pub async fn get(&self, k: &[u8]) -> String {
        match self.store().get(k).await.unwrap() {
            Some(v) => String::from_utf8_lossy(&v).to_string(),
            None => "NOT_FOUND".to_string(),
        }
    }

    pub async fn new_iter(&self) -> Iter {
        Iter::new(self.store().cursor().await.unwrap())
    }

    #[allow(clippy::unused_async)]
    pub async fn close(&mut self) {
        self.store = None;
    }

    pub async fn try_reopen(&mut self) -> Result<()> {
        self.store = None;
        let store = loop {
            let special = SpecialIo {
                base: self.io.clone(),
                faults: self.faults.clone(),
            };
            match Db::open_with(special, self.opts.clone()).await {
                Err(e) if e.kind() == ErrorKind::Locked => {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
                other => break other?,
            }
        };
        self.store = Some(store);
        Ok(())
    }

    pub async fn reopen(&mut self) {
        self.try_reopen().await.unwrap();
    }

    pub async fn reopen_with(&mut self, f: impl FnOnce(Options) -> Options) {
        self.opts = f(self.opts.clone());
        self.reopen().await;
    }

    /// C++ `TEST_CompactMemTable`: flush the memtable and let compactions settle.
    pub async fn size(&self, start: &[u8], limit: &[u8]) -> u64 {
        self.store()
            .approximate_sizes(&[(start, limit)])
            .await
            .unwrap()
            .remove(0)
    }

    pub async fn compact_mem(&self) {
        self.store().flush().await.unwrap();
        self.store().wait_idle().await.unwrap();
    }

    pub async fn compact(&self, start: &[u8], limit: &[u8]) {
        self.store()
            .compact_range(Some(start), Some(limit))
            .await
            .unwrap();
    }

    /// C++ `CompactRange(nullptr, nullptr)`.
    pub async fn compact_all(&self) {
        self.store().compact_range(None, None).await.unwrap();
    }

    pub async fn num_files_at_level(&self, level: usize) -> usize {
        self.store()
            .property(Property::NumFilesAtLevel(level))
            .await
            .unwrap()
            .unwrap()
            .parse()
            .unwrap()
    }

    pub async fn total_table_files(&self) -> usize {
        let mut total = 0;
        for level in 0..LEVELS {
            total += self.num_files_at_level(level).await;
        }
        total
    }

    pub fn files(&self) -> Vec<FileId> {
        self.io.files().into_keys().collect()
    }

    /// C++ `Contents()`: "(k->v)" for every entry, checking that a reverse scan agrees.
    pub async fn contents(&self) -> String {
        let mut forward = vec![];
        let mut iter = self.new_iter().await;
        iter.seek_to_first().await;
        while iter.valid() {
            forward.push(iter.status());
            iter.next().await;
        }
        let mut backward = vec![];
        iter.seek_to_last().await;
        while iter.valid() {
            backward.push(iter.status());
            iter.prev().await;
        }
        backward.reverse();
        assert_eq!(forward, backward);
        forward
            .iter()
            .flat_map(|e| ["(", e.as_str(), ")"])
            .collect()
    }
}
