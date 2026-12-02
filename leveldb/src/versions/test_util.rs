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
        let file = Arc::new(bytes.clone());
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

/// Writes a table with the given number and contents (must be sorted!) into `store`. The
/// sequence numbers given to keys start with `startseq`.
pub fn write_table(
    store: &mut TableStore,
    contents: &[(&[u8], &[u8], ValueType)],
    startseq: u64,
    num: u64,
) -> FileMetaHandle {
    let mut seq = startseq;
    let keys: Vec<Vec<u8>> = contents
        .iter()
        .map(|&(k, _, typ)| {
            seq += 1;
            LookupKey::new_full(k, SequenceNumber::of(seq - 1), typ)
                .internal_key()
                .as_bytes()
                .to_vec()
        })
        .collect();

    let mut tbl = TableBuilder::new(options::for_test(), Vec::new());
    for (key, &(_, value, _)) in keys.iter().zip(contents) {
        tbl.add(key, value).unwrap();
    }
    let (size, bytes) = tbl.finish_with_dst().unwrap();
    store.add(FileNum::of(num), bytes);

    Arc::new(FileMetaData {
        size,
        ..file_meta(
            num,
            contents[0].0,
            startseq,
            contents[contents.len() - 1].0,
            seq - 1,
        )
    })
}

pub fn make_version() -> (Version, TableStore) {
    let opts = options::for_test();
    let mut store = TableStore::new(opts.clone());

    // The different levels overlap in a sophisticated manner to be able to test compactions
    // and so on.
    // The sequence numbers are in "natural order", i.e. highest levels have lowest sequence
    // numbers.

    // Level 0 (overlapping)
    let f2: &[(&[u8], &[u8], ValueType)] = &[
        (b"aac", b"val1", ValueType::TypeDeletion),
        (b"aax", b"val2", ValueType::TypeValue),
        (b"aba", b"val3", ValueType::TypeValue),
        (b"bab", b"val4", ValueType::TypeValue),
        (b"bba", b"val5", ValueType::TypeValue),
    ];
    let t2 = write_table(&mut store, f2, 26, 2);
    let f1: &[(&[u8], &[u8], ValueType)] = &[
        (b"aaa", b"val1", ValueType::TypeValue),
        (b"aab", b"val2", ValueType::TypeValue),
        (b"aac", b"val3", ValueType::TypeValue),
        (b"aba", b"val4", ValueType::TypeValue),
    ];
    let t1 = write_table(&mut store, f1, 22, 1);
    // Level 1
    let f3: &[(&[u8], &[u8], ValueType)] = &[
        (b"aaa", b"val0", ValueType::TypeValue),
        (b"cab", b"val2", ValueType::TypeValue),
        (b"cba", b"val3", ValueType::TypeValue),
    ];
    let t3 = write_table(&mut store, f3, 19, 3);
    let f4: &[(&[u8], &[u8], ValueType)] = &[
        (b"daa", b"val1", ValueType::TypeValue),
        (b"dab", b"val2", ValueType::TypeValue),
        (b"dba", b"val3", ValueType::TypeValue),
    ];
    let t4 = write_table(&mut store, f4, 16, 4);
    let f5: &[(&[u8], &[u8], ValueType)] = &[
        (b"eaa", b"val1", ValueType::TypeValue),
        (b"eab", b"val2", ValueType::TypeValue),
        (b"fab", b"val3", ValueType::TypeValue),
    ];
    let t5 = write_table(&mut store, f5, 13, 5);
    // Level 2
    let f6: &[(&[u8], &[u8], ValueType)] = &[
        (b"cab", b"val1", ValueType::TypeValue),
        (b"fab", b"val2", ValueType::TypeValue),
        (b"fba", b"val3", ValueType::TypeValue),
    ];
    let t6 = write_table(&mut store, f6, 10, 6);
    let f7: &[(&[u8], &[u8], ValueType)] = &[
        (b"gaa", b"val1", ValueType::TypeValue),
        (b"gab", b"val2", ValueType::TypeValue),
        (b"gba", b"val3", ValueType::TypeValue),
        (b"gca", b"val4", ValueType::TypeDeletion),
        (b"gda", b"val5", ValueType::TypeValue),
    ];
    let t7 = write_table(&mut store, f7, 5, 7);
    // Level 3 (2 * 2 entries, for iterator behavior).
    let f8: &[(&[u8], &[u8], ValueType)] = &[
        (b"haa", b"val1", ValueType::TypeValue),
        (b"hba", b"val2", ValueType::TypeValue),
    ];
    let t8 = write_table(&mut store, f8, 3, 8);
    let f9: &[(&[u8], &[u8], ValueType)] = &[
        (b"iaa", b"val1", ValueType::TypeValue),
        (b"iba", b"val2", ValueType::TypeValue),
    ];
    let t9 = write_table(&mut store, f9, 1, 9);

    let mut v = Version::new(&opts);
    v.files[Level::ZERO] = vec![t1, t2];
    v.files[Level::of(1)] = vec![t3, t4, t5];
    v.files[Level::of(2)] = vec![t6, t7];
    v.files[Level::of(3)] = vec![t8, t9];
    (v, store)
}
