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
        Rnd(seed ^ 0x2545_f491_4f6c_dd1d | 1)
    }

    fn byte(&mut self) -> u8 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.to_le_bytes()[3]
    }

    pub fn string(&mut self, len: usize) -> Vec<u8> {
        std::iter::repeat_with(|| self.byte()).take(len).collect()
    }
}

pub fn dkey(i: usize) -> Vec<u8> {
    [b"key".as_slice(), format!("{i:06}").as_bytes()].concat()
}

pub fn default_opts() -> Options {
    Options::default().create_if_missing(true)
}

pub fn status_of(entry: Option<&Entry>) -> String {
    match entry {
        Some((k, v)) => [
            String::from_utf8_lossy(k),
            "->".into(),
            String::from_utf8_lossy(v),
        ]
        .concat(),
        None => String::from("(invalid)"),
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
        self.current = self.iter.prev().await.unwrap();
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
            Some(v) => String::from_utf8_lossy(&v).into_owned(),
            None => String::from("NOT_FOUND"),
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
        let mut sum = 0;
        for level in 0..LEVELS {
            sum += self.num_files_at_level(level).await;
        }
        sum
    }

    pub fn files(&self) -> Vec<FileId> {
        self.io.files().into_keys().collect()
    }

    /// C++ `Contents()`: "(k->v)" for every entry, checking that a reverse scan agrees.
    pub async fn contents(&self) -> String {
        let mut cur = self.new_iter().await;
        let mut ascending = Vec::new();
        cur.seek_to_first().await;
        while cur.valid() {
            ascending.push(cur.status());
            cur.next().await;
        }
        let mut descending = Vec::new();
        cur.seek_to_last().await;
        while cur.valid() {
            descending.push(cur.status());
            cur.prev().await;
        }
        descending.reverse();
        assert_eq!(ascending, descending);
        ascending
            .iter()
            .map(|e| format!("({e})"))
            .collect::<Vec<_>>()
            .concat()
    }
}
