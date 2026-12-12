#![allow(
    clippy::too_many_lines,
    clippy::type_complexity,
    clippy::assert_is_empty
)]

use crate::options::{self, Options};
use crate::table::table_builder::TableBuilder;
use crate::table::table_reader::Table;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::ErrorKind;
use crate::util::error::{Error, Result};
use crate::util::key_types::InternalKeyBuf;
use crate::util::key_types::ValueType;
use crate::util::key_types::{InternalKey, LookupKey};
use crate::util::poll_cursor::{Need, PollCursor, Polled, Supplied};
use crate::util::types::FileNum;
use crate::util::types::SequenceNumber;
use crate::versions::files::FileMetaHandle;
use crate::versions::files::{FileMetaData, NewFile};
use crate::versions::get::{GetOp, GetStep};
use crate::versions::level::Level;
use crate::versions::level_iter::LevelIter;
use crate::versions::level_iter::new_level_iter;
use crate::versions::version::{GetStats, Version};
use std::sync::Arc;

use std::collections::HashMap;

pub fn new_file(
    num: u64,
    smallest: &[u8],
    smallestix: u64,
    largest: &[u8],
    largestix: u64,
) -> FileMetaHandle {
    Arc::new(file_meta(num, smallest, smallestix, largest, largestix))
}

pub fn file_meta(
    num: u64,
    smallest: &[u8],
    smallestix: u64,
    largest: &[u8],
    largestix: u64,
) -> FileMetaData {
    FileMetaData {
        allowed_seeks: 10,
        size: 163_840,
        num: FileNum::of(num),
        smallest: LookupKey::new(smallest, SequenceNumber::of(smallestix))
            .internal_key()
            .to_owned(),
        largest: LookupKey::new(largest, SequenceNumber::of(largestix))
            .internal_key()
            .to_owned(),
    }
}

pub fn manifest_file(num: u64, smallest: &[u8], largest: &[u8]) -> NewFile {
    NewFile {
        num: FileNum::of(num),
        size: 100,
        smallest: InternalKeyBuf::new(smallest, SequenceNumber::of(5), ValueType::Value),
        largest: InternalKeyBuf::new(largest, SequenceNumber::of(1), ValueType::Value),
    }
}

pub struct TableStore {
    pub opt: Options,
    bytes: HashMap<FileNum, Vec<u8>>,
    tables: HashMap<FileNum, Arc<Table>>,
}

impl TableStore {
    pub fn new(opt: Options) -> TableStore {
        TableStore {
            opt,
            bytes: HashMap::new(),
            tables: HashMap::new(),
        }
    }

    pub fn add(&mut self, num: FileNum, bytes: Vec<u8>) {
        let file = bytes::Bytes::copy_from_slice(&bytes);
        let table = Table::new(num, self.opt.clone(), file, bytes.len()).unwrap();
        self.bytes.insert(num, bytes);
        self.tables.insert(num, table);
    }

    pub fn remove(&mut self, num: FileNum) {
        self.bytes.remove(&num);
        self.tables.remove(&num);
    }

    pub fn flip_bit(&mut self, num: FileNum, offset: usize) {
        let mut bytes = self.bytes[&num].clone();
        bytes[offset] ^= 0x80;
        self.add(num, bytes);
    }

    pub fn resolve(&self, need: &Need) -> Result<Supplied> {
        let missing = || Error::new(ErrorKind::NotFound, "no such table");
        match need {
            Need::Table { file, .. } => self
                .tables
                .get(file)
                .cloned()
                .map(Supplied::Table)
                .ok_or_else(missing),
            Need::Block {
                file,
                request,
                verify,
            } => self
                .tables
                .get(file)
                .ok_or_else(missing)?
                .load_block(*request, *verify)
                .map(Supplied::Block),
        }
    }

    pub fn get(
        &self,
        version: &Version,
        key: InternalKey<'_>,
    ) -> Result<(Option<Vec<u8>>, GetStats)> {
        let parsed = key.parse()?;
        let owned = LookupKey::with_type(parsed.user_key, parsed.seq, parsed.value_type);
        let mut op = GetOp::start(owned);
        let mut step = op.poll(version);
        loop {
            match step {
                GetStep::Done(value, stats) => return Ok((value, stats)),
                GetStep::Need(need) => step = op.supply(self.resolve(&need), version)?,
            }
        }
    }
}

pub struct Driven<'a> {
    pub iter: LevelIter,
    pub store: &'a TableStore,
    pub needs: usize,
}

impl<'a> Driven<'a> {
    pub fn new(iter: LevelIter, store: &'a TableStore) -> Driven<'a> {
        Driven {
            iter,
            store,
            needs: 0,
        }
    }

    pub fn level(version: &Version, store: &'a TableStore, level: Level) -> Driven<'a> {
        let iter = new_level_iter(version.files[level].clone(), version.user_cmp.clone());
        Driven::new(iter, store)
    }

    fn settle(&mut self, mut poll: Polled) {
        while let Err(need) = poll {
            self.needs += 1;
            poll = self.iter.supply(self.store.resolve(&need));
        }
    }
}

impl EntryCursor for Driven<'_> {
    fn is_valid(&self) -> bool {
        self.iter.is_valid()
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.iter.entry()
    }

    fn rewind(&mut self) {
        self.iter.rewind();
    }

    fn failure(&self) -> Result<()> {
        self.iter.failure()
    }
}

impl BlockingCursor for Driven<'_> {
    fn step_forward(&mut self) -> bool {
        let poll = self.iter.poll_step_forward();
        self.settle(poll);
        self.iter.is_valid()
    }

    fn seek_ge(&mut self, key: &[u8]) {
        let poll = self.iter.poll_seek_ge(key);
        self.settle(poll);
    }

    fn seek_last(&mut self) {
        let poll = self.iter.poll_seek_last();
        self.settle(poll);
    }

    fn step_back(&mut self) -> bool {
        let poll = self.iter.poll_step_back();
        self.settle(poll);
        self.iter.is_valid()
    }
}

type Row<'a> = (&'a [u8], &'a [u8], ValueType);

/// Writes a table with the given number and sorted contents into `store`. Sequence numbers start
/// at `startseq`.
pub fn write_table(
    store: &mut TableStore,
    contents: &[Row<'_>],
    startseq: u64,
    num: u64,
) -> FileMetaHandle {
    let mut builder = TableBuilder::new(options::for_test(), Vec::new());
    let mut last_seq = startseq;
    for (offset, &(user, value, kind)) in (startseq..).zip(contents) {
        let key = LookupKey::with_type(user, SequenceNumber::of(offset), kind);
        builder.add(key.internal_key().as_bytes(), value).unwrap();
        last_seq = offset;
    }
    let (size, bytes) = builder.finish_with_dst().unwrap();
    store.add(FileNum::of(num), bytes);

    let (first, last) = (contents.first().unwrap().0, contents.last().unwrap().0);
    Arc::new(FileMetaData {
        size,
        ..file_meta(num, first, startseq, last, last_seq)
    })
}

const L0_TABLES: [(u64, u64, &[Row<'static>]); 2] = [
    (
        1,
        22,
        &[
            (b"aaa", b"val1", ValueType::Value),
            (b"aab", b"val2", ValueType::Value),
            (b"aac", b"val3", ValueType::Value),
            (b"aba", b"val4", ValueType::Value),
        ],
    ),
    (
        2,
        26,
        &[
            (b"aac", b"val1", ValueType::Deletion),
            (b"aax", b"val2", ValueType::Value),
            (b"aba", b"val3", ValueType::Value),
            (b"bab", b"val4", ValueType::Value),
            (b"bba", b"val5", ValueType::Value),
        ],
    ),
];

const DEEPER_TABLES: [(usize, &[(u64, u64, &[Row<'static>])]); 3] = [
    (
        1,
        &[
            (
                3,
                19,
                &[
                    (b"aaa", b"val0", ValueType::Value),
                    (b"cab", b"val2", ValueType::Value),
                    (b"cba", b"val3", ValueType::Value),
                ],
            ),
            (
                4,
                16,
                &[
                    (b"daa", b"val1", ValueType::Value),
                    (b"dab", b"val2", ValueType::Value),
                    (b"dba", b"val3", ValueType::Value),
                ],
            ),
            (
                5,
                13,
                &[
                    (b"eaa", b"val1", ValueType::Value),
                    (b"eab", b"val2", ValueType::Value),
                    (b"fab", b"val3", ValueType::Value),
                ],
            ),
        ],
    ),
    (
        2,
        &[
            (
                6,
                10,
                &[
                    (b"cab", b"val1", ValueType::Value),
                    (b"fab", b"val2", ValueType::Value),
                    (b"fba", b"val3", ValueType::Value),
                ],
            ),
            (
                7,
                5,
                &[
                    (b"gaa", b"val1", ValueType::Value),
                    (b"gab", b"val2", ValueType::Value),
                    (b"gba", b"val3", ValueType::Value),
                    (b"gca", b"val4", ValueType::Deletion),
                    (b"gda", b"val5", ValueType::Value),
                ],
            ),
        ],
    ),
    (
        3,
        &[
            (
                8,
                3,
                &[
                    (b"haa", b"val1", ValueType::Value),
                    (b"hba", b"val2", ValueType::Value),
                ],
            ),
            (
                9,
                1,
                &[
                    (b"iaa", b"val1", ValueType::Value),
                    (b"iba", b"val2", ValueType::Value),
                ],
            ),
        ],
    ),
];

/// A version with two overlapping files at level 0 and ordered files at levels 1 to 3, backed by
/// real tables in the returned store.
pub fn make_version() -> (Version, TableStore) {
    let opts = options::for_test();
    let mut store = TableStore::new(opts.clone());
    let mut version = Version::new(&opts);

    for (num, startseq, rows) in L0_TABLES {
        let file = write_table(&mut store, rows, startseq, num);
        version.files[Level::ZERO].push(file);
    }
    for (level, tables) in DEEPER_TABLES {
        for &(num, startseq, rows) in tables {
            let file = write_table(&mut store, rows, startseq, num);
            version.files[Level::of(level)].push(file);
        }
    }
    (version, store)
}
