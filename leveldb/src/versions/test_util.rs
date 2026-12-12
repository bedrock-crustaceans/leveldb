#![allow(
    clippy::too_many_lines,
    clippy::type_complexity,
    clippy::assert_is_empty
)]

use crate::engine::sansio::{Need, Poll, PollIterator, Supplied};
use crate::options::{self, Options};
use crate::table::table_builder::TableBuilder;
use crate::table::table_reader::Table;
use crate::util::error::ErrorKind;
use crate::util::error::{Error, Result};
use crate::util::iterator::LdbIterator;
use crate::util::key_types::InternalKeyBuf;
use crate::util::key_types::ValueType;
use crate::util::key_types::{InternalKey, LookupKey};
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
        smallest: InternalKeyBuf::new(smallest, SequenceNumber::of(5), ValueType::TypeValue),
        largest: InternalKeyBuf::new(largest, SequenceNumber::of(1), ValueType::TypeValue),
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
        let owned = LookupKey::new_full(parsed.user_key, parsed.seq, parsed.value_type);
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

    fn settle(&mut self, mut poll: Poll) {
        while let Err(need) = poll {
            self.needs += 1;
            poll = self.iter.supply(self.store.resolve(&need));
        }
    }
}

impl LdbIterator for Driven<'_> {
    fn advance(&mut self) -> bool {
        let poll = self.iter.poll_advance();
        self.settle(poll);
        self.iter.valid()
    }
    fn current_entry(&self) -> Option<(&[u8], &[u8])> {
        self.iter.current_entry()
    }
    fn seek(&mut self, key: &[u8]) {
        let poll = self.iter.poll_seek(key);
        self.settle(poll);
    }
    fn reset(&mut self) {
        self.iter.reset();
    }
    fn valid(&self) -> bool {
        self.iter.valid()
    }
    fn seek_to_last(&mut self) {
        let poll = self.iter.poll_seek_to_last();
        self.settle(poll);
    }
    fn prev(&mut self) -> bool {
        let poll = self.iter.poll_prev();
        self.settle(poll);
        self.iter.valid()
    }
    fn status(&self) -> Result<()> {
        self.iter.status()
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
        let key = LookupKey::new_full(user, SequenceNumber::of(offset), kind);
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
            (b"aaa", b"val1", ValueType::TypeValue),
            (b"aab", b"val2", ValueType::TypeValue),
            (b"aac", b"val3", ValueType::TypeValue),
            (b"aba", b"val4", ValueType::TypeValue),
        ],
    ),
    (
        2,
        26,
        &[
            (b"aac", b"val1", ValueType::TypeDeletion),
            (b"aax", b"val2", ValueType::TypeValue),
            (b"aba", b"val3", ValueType::TypeValue),
            (b"bab", b"val4", ValueType::TypeValue),
            (b"bba", b"val5", ValueType::TypeValue),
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
                    (b"aaa", b"val0", ValueType::TypeValue),
                    (b"cab", b"val2", ValueType::TypeValue),
                    (b"cba", b"val3", ValueType::TypeValue),
                ],
            ),
            (
                4,
                16,
                &[
                    (b"daa", b"val1", ValueType::TypeValue),
                    (b"dab", b"val2", ValueType::TypeValue),
                    (b"dba", b"val3", ValueType::TypeValue),
                ],
            ),
            (
                5,
                13,
                &[
                    (b"eaa", b"val1", ValueType::TypeValue),
                    (b"eab", b"val2", ValueType::TypeValue),
                    (b"fab", b"val3", ValueType::TypeValue),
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
                    (b"cab", b"val1", ValueType::TypeValue),
                    (b"fab", b"val2", ValueType::TypeValue),
                    (b"fba", b"val3", ValueType::TypeValue),
                ],
            ),
            (
                7,
                5,
                &[
                    (b"gaa", b"val1", ValueType::TypeValue),
                    (b"gab", b"val2", ValueType::TypeValue),
                    (b"gba", b"val3", ValueType::TypeValue),
                    (b"gca", b"val4", ValueType::TypeDeletion),
                    (b"gda", b"val5", ValueType::TypeValue),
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
                    (b"haa", b"val1", ValueType::TypeValue),
                    (b"hba", b"val2", ValueType::TypeValue),
                ],
            ),
            (
                9,
                1,
                &[
                    (b"iaa", b"val1", ValueType::TypeValue),
                    (b"iba", b"val2", ValueType::TypeValue),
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
