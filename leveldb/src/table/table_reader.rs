use crate::engine::sansio::{Need, Poll, PollIterator, Supplied, mismatch};
use crate::options::Options;
use crate::table::block::{Block, BlockIter};
use crate::table::blockhandle::BlockHandle;
use crate::table::filter;
use crate::table::filter_block::FilterBlockReader;
use crate::table::format::Footer;
use crate::table::table_block::{self, ReadRequest};
use crate::table::table_open::{Opening, TableMeta, TableOpen};
#[cfg(test)]
use crate::table::table_open::{parse_footer, plan_footer_read};
use crate::util::cmp::Comparator;
use crate::util::error::{self, Error, Result, err};
use crate::util::iterator::LdbIterator;
use crate::util::types::FileNum;

use std::cmp::Ordering;
use std::sync::Arc;

#[cfg(test)]
fn read_footer(src: &[u8], size: usize) -> Result<Footer> {
    let request = plan_footer_read(size)?;
    parse_footer(&table_block::fetch(src, request))
}

/// How a [`TableIterator`] reads the table's data blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableReadOptions {
    /// Verify the checksum of every data block read from the file.
    pub verify_checksums: bool,
    /// Step over data blocks that cannot be read instead of stopping at the first one, as
    /// LevelDB's `TwoLevelIterator` does; `status()` still reports the first error. Only meant for
    /// salvaging what is left of a damaged table.
    pub skip_unreadable_blocks: bool,
}

/// A table reader. It is shared (`Arc`) by the table cache and by every iterator over it.
pub struct Table {
    file_num: FileNum,
    file_size: usize,

    opt: Arc<Options>,
    source: Option<Arc<Vec<u8>>>,

    footer: Footer,
    indexblock: Block,
    filters: Option<FilterBlockReader>,
}

impl Table {
    /// Creates a new table reader operating on unformatted keys (i.e., `UserKey`).
    fn new_raw(
        file_num: FileNum,
        opt: impl Into<Arc<Options>>,
        file: Arc<Vec<u8>>,
        size: usize,
    ) -> Result<Arc<Table>> {
        let opt = opt.into();
        let mut open = TableOpen::start(opt.clone(), size)?;
        let meta = loop {
            let data = Ok(table_block::fetch(&file, open.request()));
            match open.supply(data)? {
                Opening::Pending(next) => open = next,
                Opening::Done(meta) => break meta,
            }
        };
        Ok(Table::from_open(file_num, opt, size, meta, Some(file)))
    }

    pub fn from_open(
        file_num: FileNum,
        opt: Arc<Options>,
        size: usize,
        meta: TableMeta,
        source: Option<Arc<Vec<u8>>>,
    ) -> Arc<Table> {
        Arc::new(Table {
            file_num,
            file_size: size,
            opt,
            source,
            footer: meta.footer,
            filters: meta.filters,
            indexblock: meta.index,
        })
    }

    /// Creates a new table reader operating on internal keys (i.e., `InternalKey`). This means
    /// that a different comparator (`InternalKeyCmp`) and a different filter policy
    /// (`InternalFilterPolicy`) are used.
    pub fn internal_options(mut opt: Options) -> Options {
        opt.cmp = Comparator::internal(opt.cmp.clone());
        opt.filter_policy = opt
            .filter_policy
            .map(|policy| -> filter::SharedFilterPolicy {
                Arc::new(filter::InternalFilterPolicy::new(policy))
            });
        opt
    }

    pub fn new(
        file_num: FileNum,
        opt: Options,
        file: Arc<Vec<u8>>,
        size: usize,
    ) -> Result<Arc<Table>> {
        Table::new_raw(file_num, Table::internal_options(opt), file, size)
    }

    pub fn file_num(&self) -> FileNum {
        self.file_num
    }

    pub fn size(&self) -> usize {
        self.file_size
    }

    pub fn verifies_checksums(&self) -> bool {
        self.opt.verify_checksums
    }

    pub fn plan_block(&self, location: &BlockHandle) -> Result<ReadRequest> {
        table_block::plan_block_read(location, self.file_size)
    }

    pub fn decode_block(
        &self,
        request: ReadRequest,
        bytes: Vec<u8>,
        verify_checksums: bool,
    ) -> Result<Block> {
        Table::decode_block_with(&self.opt, request, bytes, verify_checksums)
    }

    pub fn is_costly_decode(
        opt: &Options,
        request: ReadRequest,
        bytes: &[u8],
        verify_checksums: bool,
    ) -> bool {
        table_block::is_costly_decode(request, bytes, verify_checksums, opt.inline_decode_limit)
    }

    pub fn decode_block_from(
        &self,
        request: ReadRequest,
        window: &Arc<Vec<u8>>,
        start: usize,
        verify_checksums: bool,
    ) -> Result<Block> {
        table_block::decode_table_block_from(
            self.opt.cmp.clone(),
            &self.opt.compressor_list,
            verify_checksums,
            request,
            window,
            start,
        )
    }

    pub fn decode_block_with(
        opt: &Options,
        request: ReadRequest,
        bytes: Vec<u8>,
        verify_checksums: bool,
    ) -> Result<Block> {
        table_block::decode_table_block(
            opt.cmp.clone(),
            &opt.compressor_list,
            verify_checksums,
            request,
            bytes,
        )
    }

    pub fn load_block(&self, request: ReadRequest, verify_checksums: bool) -> Result<Block> {
        let Some(source) = &self.source else {
            return err(
                error::ErrorKind::NotSupported,
                "this table's blocks are supplied by its owner",
            );
        };
        let bytes = table_block::fetch(source, request);
        self.decode_block(request, bytes, verify_checksums)
    }

    #[cfg(test)]
    fn read_block(&self, location: &BlockHandle, verify_checksums: bool) -> Result<Block> {
        let request = self.plan_block(location)?;
        self.load_block(request, verify_checksums)
    }

    /// Returns the offset of the block that contains `key`.
    pub fn approx_offset_of(&self, key: &[u8]) -> usize {
        let mut iter = self.indexblock.iter();

        iter.seek(key);

        let offset = match iter.value().and_then(BlockHandle::decode) {
            Some((location, _)) => location.offset(),
            // On a corrupt index entry, fall back to the metaindex offset instead of panicking.
            None => self.footer.meta_index.offset(),
        };
        // Saturate rather than truncate an offset past `usize::MAX` (only possible on 32-bit
        // targets), which lies beyond any file anyway.
        usize::try_from(offset).unwrap_or(usize::MAX)
    }

    /// Returns an iterator over the table that reads its data blocks as `read_opts` says.
    pub fn iter_with(self: &Arc<Self>, read_opts: TableReadOptions) -> TableIterator {
        TableIterator {
            current_block: None,
            current_block_off: 0,
            index_block: self.indexblock.iter(),
            table: self.clone(),
            read_opts,
            err: None,
            awaiting: None,
        }
    }

    /// An iterator that verifies checksums as `Options::verify_checksums` says.
    pub fn iter(self: &Arc<Self>) -> TableIterator {
        self.iter_with(TableReadOptions {
            verify_checksums: self.opt.verify_checksums,
            skip_unreadable_blocks: false,
        })
    }

    /// Like `iter`, but verifies the checksum of every block it reads from the file, whatever
    /// `Options::verify_checksums` says.
    pub fn verifying_iter(self: &Arc<Self>) -> TableIterator {
        self.iter_with(TableReadOptions {
            verify_checksums: true,
            skip_unreadable_blocks: false,
        })
    }

    /// Like `iter`, but steps over data blocks that cannot be read (see
    /// [`TableReadOptions::skip_unreadable_blocks`]).
    pub fn salvage_iter(self: &Arc<Self>) -> TableIterator {
        self.iter_with(TableReadOptions {
            verify_checksums: self.opt.verify_checksums,
            skip_unreadable_blocks: true,
        })
    }

    /// Looks `key` up, as LevelDB's `Table::InternalGet`: finds the first entry at or after `key`
    /// in the block that would hold `key`, and returns what `saver` makes of that entry's key and
    /// value. Returns `None` without calling `saver` if there is no such entry, or if the filter
    /// rules `key` out.
    ///
    /// The entry need not match `key`: with internal keys it is the newest version of `key`'s
    /// user key at or below its sequence number, if there is one, but may be another user key.
    /// Only the caller's comparator can tell whether it is acceptable, so `saver` decides.
    pub fn locate_block(&self, key: &[u8]) -> Result<Option<BlockHandle>> {
        let mut index_iter = self.indexblock.iter();
        index_iter.seek(key);
        index_iter.status()?;

        let Some((last_in_block, h)) = index_iter.current_entry() else {
            return Ok(None);
        };
        // An index separator can equal the block's last key, so only a key past it is absent.
        if self.opt.cmp.cmp(key, last_in_block) == Ordering::Greater {
            return Ok(None);
        }
        let Some((handle, _)) = BlockHandle::decode(h) else {
            return err(
                error::ErrorKind::Corruption,
                &format!("Couldn't decode corrupt blockhandle {h:?}"),
            );
        };

        if let Some(filters) = &self.filters
            && !filters.key_may_match(handle.offset(), key)
        {
            return Ok(None);
        }
        Ok(Some(handle))
    }

    pub fn get_in_block<R>(
        &self,
        block: &Block,
        key: &[u8],
        saver: impl FnOnce(&[u8], &[u8]) -> Option<R>,
    ) -> Result<Option<R>> {
        let mut iter = block.iter();
        iter.seek(key);
        iter.status()?;
        match iter.current_entry() {
            Some((k, v)) if self.opt.cmp.cmp(k, key) >= Ordering::Equal => Ok(saver(k, v)),
            _ => Ok(None),
        }
    }

    #[cfg(test)]
    /// Looks `key` up, as LevelDB's `Table::InternalGet`: finds the first entry at or after `key`
    /// in the block that would hold `key`, and returns what `saver` makes of that entry's key and
    /// value. Returns `None` without calling `saver` if there is no such entry, or if the filter
    /// rules `key` out.
    ///
    /// The entry need not match `key`: with internal keys it is the newest version of `key`'s
    /// user key at or below its sequence number, if there is one, but may be another user key.
    /// Only the caller's comparator can tell whether it is acceptable, so `saver` decides.
    pub fn get_with<R>(
        &self,
        key: &[u8],
        saver: impl FnOnce(&[u8], &[u8]) -> Option<R>,
    ) -> Result<Option<R>> {
        let Some(handle) = self.locate_block(key)? else {
            return Ok(None);
        };
        let block = self.read_block(&handle, self.opt.verify_checksums)?;
        self.get_in_block(&block, key, saver)
    }
}

/// This iterator is a two-level iterator (LevelDB's `TwoLevelIterator`); it uses an index block in
/// order to get an offset hint into the data blocks.
pub struct TableIterator {
    // A TableIterator is independent of its table (on the syntax level -- it doesn't know its
    // Table's lifetime). This is mainly required by the dynamic iterators used everywhere, where a
    // lifetime makes things like returning an iterator from a function neigh-impossible.
    //
    // Instead, the iterator holds a reference-counted pointer to its table.
    table: Arc<Table>,
    read_opts: TableReadOptions,
    current_block: Option<BlockIter>,
    /// The offset of the current data block in the table file.
    current_block_off: u64,
    index_block: BlockIter,
    /// The first error hit reading a data block. Unlike LevelDB's `TwoLevelIterator`, which records
    /// it but carries on with the next block, the iterator stops there for good (unless
    /// `read_opts.skip_unreadable_blocks`): the entries after it would otherwise be presented as if
    /// nothing were missing.
    err: Option<Error>,
    awaiting: Option<Awaiting>,
}

enum Then {
    Seek(Vec<u8>),
    Advance,
    Last,
}

#[derive(Clone, Copy)]
enum Direction {
    Forward,
    Backward,
}

struct Awaiting {
    handle: BlockHandle,
    then: Then,
    resume: Direction,
}

impl TableIterator {
    // Loads the block the index iterator is at and applies `then` to it, or asks for its bytes. On
    // a miss the iterator waits in `awaiting` until `supply` resumes it.
    fn load(&mut self, then: Then, resume: Direction) -> Poll {
        let Some((handle, _)) = self.index_block.value().and_then(BlockHandle::decode) else {
            let e = Error::new(
                error::ErrorKind::Corruption,
                "Couldn't decode corrupt block handle",
            );
            self.apply(None, Err(e), then);
            return Ok(());
        };
        match self.table.plan_block(&handle) {
            Ok(request) => {
                self.awaiting = Some(Awaiting {
                    handle,
                    then,
                    resume,
                });
                Err(Need::Block {
                    file: self.table.file_num,
                    request,
                    verify: self.read_opts.verify_checksums,
                })
            }
            Err(e) => {
                self.apply(Some(handle), Err(e), then);
                Ok(())
            }
        }
    }

    fn apply(&mut self, handle: Option<BlockHandle>, block: Result<Block>, then: Then) {
        match block {
            Ok(block) => {
                let mut iter = block.iter();
                match then {
                    Then::Seek(to) => iter.seek(&to),
                    Then::Advance => {
                        iter.advance();
                    }
                    Then::Last => iter.seek_to_last(),
                }
                self.current_block = Some(iter);
                if let Some(handle) = handle {
                    self.current_block_off = handle.offset();
                }
            }
            Err(e) => self.save_error(e),
        }
    }

    // Records `e` unless an earlier error is recorded already.
    fn save_error(&mut self, e: Error) {
        self.err.get_or_insert(e);
    }

    // Whether an error has ended the iteration.
    fn stopped(&self) -> bool {
        self.err.is_some() && !self.read_opts.skip_unreadable_blocks
    }

    // Drops the current data block, recording the error it stopped at, if any (LevelDB's
    // SetDataIterator).
    fn release_block(&mut self) {
        if let Some(Err(e)) = self.current_block.take().as_ref().map(LdbIterator::status) {
            self.save_error(e);
        }
    }

    // Moves to the first entry of the next data block that has one (LevelDB's
    // SkipEmptyDataBlocksForward). The iterator is exhausted with the index, and stops at a block
    // that cannot be read.
    fn skip_empty_blocks_forward(&mut self) -> Poll {
        while !self.valid() {
            self.release_block();
            if self.stopped() || !self.index_block.advance() {
                return Ok(());
            }
            self.load(Then::Advance, Direction::Forward)?;
        }
        Ok(())
    }

    // Moves to the last entry of the previous data block that has one (LevelDB's
    // SkipEmptyDataBlocksBackward). The iterator is exhausted with the index, and stops at a block
    // that cannot be read.
    fn skip_empty_blocks_backward(&mut self) -> Poll {
        while !self.valid() {
            self.release_block();
            if self.stopped() || !self.index_block.prev() {
                return Ok(());
            }
            self.load(Then::Last, Direction::Backward)?;
        }
        Ok(())
    }
}

impl PollIterator for TableIterator {
    fn poll_advance(&mut self) -> Poll {
        self.awaiting = None;
        if let Some(ref mut cb) = self.current_block
            && cb.advance()
        {
            return Ok(());
        }
        self.skip_empty_blocks_forward()
    }

    fn poll_seek(&mut self, to: &[u8]) -> Poll {
        self.awaiting = None;
        if self.stopped() {
            return Ok(());
        }
        self.release_block();
        self.index_block.seek(to);

        // Seek past the last key: the index is exhausted, and so is this iterator.
        if !self.index_block.valid() {
            return Ok(());
        }

        self.load(Then::Seek(to.to_vec()), Direction::Forward)?;
        // `to` may sort after the block's last key but not after its index separator, in which
        // case its successor is the first entry of a following block.
        self.skip_empty_blocks_forward()
    }

    fn poll_prev(&mut self) -> Poll {
        self.awaiting = None;
        let Some(cb) = self.current_block.as_mut().filter(|cb| cb.valid()) else {
            return Ok(());
        };
        if cb.prev() {
            return Ok(());
        }
        self.skip_empty_blocks_backward()
    }

    fn poll_seek_to_last(&mut self) -> Poll {
        self.awaiting = None;
        if self.stopped() {
            return Ok(());
        }
        self.release_block();
        self.index_block.seek_to_last();
        if !self.index_block.valid() {
            return Ok(());
        }
        self.load(Then::Last, Direction::Backward)?;
        self.skip_empty_blocks_backward()
    }

    fn supply(&mut self, supplied: Result<Supplied>) -> Poll {
        let Some(Awaiting {
            handle,
            then,
            resume,
        }) = self.awaiting.take()
        else {
            return Ok(());
        };
        let block = supplied.and_then(|supplied| match supplied {
            Supplied::Block(block) => Ok(block),
            Supplied::Table(_) => Err(mismatch()),
        });
        self.apply(Some(handle), block, then);
        match resume {
            Direction::Forward => self.skip_empty_blocks_forward(),
            Direction::Backward => self.skip_empty_blocks_backward(),
        }
    }

    fn resolve(&self, need: &Need) -> Result<Supplied> {
        match need {
            Need::Block { request, .. } => self
                .table
                .load_block(*request, self.read_opts.verify_checksums)
                .map(Supplied::Block),
            Need::Table { .. } => Err(mismatch()),
        }
    }

    fn rewind(&mut self) {
        self.awaiting = None;
        self.index_block.reset();
        self.release_block();
    }
    fn is_valid(&self) -> bool {
        self.current_block.is_some() && (self.current_block.as_ref().unwrap().valid())
    }
    fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.current_block.as_ref()?.current_entry()
    }
    fn failure(&self) -> Result<()> {
        self.index_block.status()?;
        if let Some(e) = &self.err {
            return Err(e.clone());
        }
        self.current_block
            .as_ref()
            .map_or(Ok(()), LdbIterator::status)
    }
}

#[cfg(test)]
mod tests {
    use crate::table::block;
    use crate::table::filter::BloomPolicy;
    use crate::table::table_builder::TableBuilder;
    use crate::util::iterator::LdbIterator;
    use crate::util::key_types::LookupKey;
    use crate::util::test_util::{LdbIteratorIter, test_iterator_properties};
    use crate::util::types::SequenceNumber;
    use crate::{compressor, options};

    use super::*;

    fn build_data() -> Vec<(&'static str, &'static str)> {
        vec![
            // block 1
            ("abc", "def"),
            ("abd", "dee"),
            ("bcd", "asa"),
            // block 2
            ("bsr", "a00"),
            ("xyz", "xxx"),
            ("xzz", "yyy"),
            // block 3
            ("zzz", "111"),
        ]
    }

    // Build a table containing raw keys (no format). It returns (vector, length) for convenience
    // reason, a call f(v, v.len()) doesn't work for borrowing reasons.
    fn build_table(data: &[(&'static str, &'static str)]) -> (Vec<u8>, usize) {
        let mut d = Vec::with_capacity(512);
        let mut opt = options::for_test();
        opt.block_restart_interval = 2;
        opt.block_size = 32;
        opt.compressor = Some(compressor::SnappyCompressor::ID);

        {
            // Uses the standard comparator in opt.
            let mut b = TableBuilder::new_raw(opt, &mut d);

            for &(k, v) in data {
                b.add(k.as_bytes(), v.as_bytes()).unwrap();
            }

            b.finish().unwrap();
        }

        let size = d.len();
        (d, size)
    }

    // Build a table containing keys in InternalKey format.
    fn build_internal_table() -> (Vec<u8>, usize) {
        let mut d = Vec::with_capacity(512);
        let mut opt = options::for_test();
        opt.block_restart_interval = 1;
        opt.block_size = 32;
        opt.filter_policy = Some(Arc::new(BloomPolicy::new(4)));

        let mut i = 1_u64;
        let data: Vec<(Vec<u8>, &'static str)> = build_data()
            .into_iter()
            .map(|(k, v)| {
                i += 1;
                (
                    LookupKey::new(k.as_bytes(), SequenceNumber::of(i))
                        .internal_key()
                        .as_bytes()
                        .to_vec(),
                    v,
                )
            })
            .collect();

        {
            // Uses InternalKeyCmp
            let mut b = TableBuilder::new(opt, &mut d);

            for (k, v) in &data {
                b.add(k.as_slice(), v.as_bytes()).unwrap();
            }

            b.finish().unwrap();
        }

        let size = d.len();

        (d, size)
    }

    /// The entry `Table::get_with` hands its saver for `key`.
    fn next_entry(table: &Table, key: &[u8]) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        table.get_with(key, |k, v| Some((k.to_vec(), v.to_vec())))
    }

    fn wrap_buffer(src: Vec<u8>) -> Arc<Vec<u8>> {
        Arc::new(src)
    }

    /// `n` as an index into an in-memory table.
    fn ix(n: u64) -> usize {
        usize::try_from(n).unwrap()
    }

    // Returns a table built by `build_table` with a byte flipped in its `n`th data block.
    fn build_table_with_corrupt_block(n: usize) -> (Vec<u8>, usize) {
        let (mut src, size) = build_table(&build_data());
        let table = Table::new_raw(
            FileNum::of(1),
            options::for_test(),
            wrap_buffer(src.clone()),
            size,
        )
        .unwrap();
        let mut index = table.indexblock.iter();
        for _ in 0..=n {
            assert!(index.advance());
        }
        let (handle, _) = BlockHandle::decode(&index.current().unwrap().1).unwrap();
        src[ix(handle.offset())] ^= 0xff;
        (src, size)
    }

    #[test]
    fn test_cpp_port_table_approximate_offset_of_plain() {
        fn between(off: usize, low: usize, high: usize) {
            assert!(
                off >= low && off <= high,
                "offset {off} not in [{low}, {high}]"
            );
        }

        let mut d = Vec::new();
        let mut opt = options::for_test();
        opt.block_size = 1024;
        opt.compressor = None;

        let data: Vec<(&[u8], Vec<u8>)> = vec![
            (&b"k01"[..], b"hello".to_vec()),
            (&b"k02"[..], b"hello2".to_vec()),
            (&b"k03"[..], vec![b'x'; 10000]),
            (&b"k04"[..], vec![b'x'; 200_000]),
            (&b"k05"[..], vec![b'x'; 300_000]),
            (&b"k06"[..], b"hello3".to_vec()),
            (&b"k07"[..], vec![b'x'; 100_000]),
        ];
        {
            let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
            for (k, v) in &data {
                b.add(k, v).unwrap();
            }
            b.finish().unwrap();
        }
        let size = d.len();
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();

        between(table.approx_offset_of(b"abc"), 0, 0);
        between(table.approx_offset_of(b"k01"), 0, 0);
        between(table.approx_offset_of(b"k01a"), 0, 0);
        between(table.approx_offset_of(b"k02"), 0, 0);
        between(table.approx_offset_of(b"k03"), 0, 0);
        between(table.approx_offset_of(b"k04"), 10000, 11000);
        between(table.approx_offset_of(b"k04a"), 210_000, 211_000);
        between(table.approx_offset_of(b"k05"), 210_000, 211_000);
        between(table.approx_offset_of(b"k06"), 510_000, 511_000);
        between(table.approx_offset_of(b"k07"), 510_000, 511_000);
        between(table.approx_offset_of(b"xyz"), 610_000, 612_000);
    }

    #[test]
    fn test_table_approximate_offset() {
        let (src, size) = build_table(&build_data());
        let mut opt = options::for_test();
        opt.block_size = 32;
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();

        // These small data blocks do not compress by more than 12.5%, so the builder stores them
        // uncompressed (NoCompression). Each block is therefore 2 bytes smaller than if the bloated
        // snappy output were kept, shifting the later block offsets down accordingly.
        let expected_offsets = [0, 0, 0, 42, 42, 42, 86];
        for (i, (k, _)) in LdbIteratorIter::wrap(&mut iter).enumerate() {
            assert_eq!(expected_offsets[i], table.approx_offset_of(&k));
        }

        // Key-past-last returns offset of metaindex block.
        assert_eq!(132, table.approx_offset_of("{aa".as_bytes()));
    }

    #[test]
    fn test_table_approx_offset_corrupt_index() {
        use crate::table::block_builder::BlockBuilder;

        // Build a valid table, then replace its index block with one whose only entry has a value
        // that is NOT a decodable BlockHandle (a lone 0xff is an unterminated varint).
        let (src, size) = build_table(&build_data());
        let mut opt = options::for_test();
        opt.block_size = 32;
        let mut table =
            Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src), size).unwrap();

        let mut bb = BlockBuilder::new(opt.clone());
        bb.add(b"zzz", &[0xff]);
        let corrupt_index = block::Block::new(opt.cmp, bb.finish().unwrap()).unwrap();
        Arc::get_mut(&mut table).unwrap().indexblock = corrupt_index;

        // Must fall back to the metaindex offset rather than panicking on the corrupt handle.
        let fallback = ix(table.footer.meta_index.offset());
        assert_eq!(table.approx_offset_of(b"abc"), fallback);
    }

    // Like `approx_offset_of` and `TableIterator::load_indexed_block`, `Table::get_with` must handle a
    // non-decodable index-block BlockHandle gracefully rather than panicking: a corrupt on-disk
    // index block whose entry value isn't a valid varint-encoded BlockHandle should surface as
    // `Result::Err(Corruption)`.
    #[test]
    fn test_table_get_corrupt_index_errors() {
        use crate::table::block_builder::BlockBuilder;

        let (src, size) = build_table(&build_data());
        let mut opt = options::for_test();
        opt.block_size = 32;
        let mut table =
            Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src), size).unwrap();

        // Same corruption as `test_table_approx_offset_corrupt_index`: an index entry whose value
        // is an unterminated varint, i.e. not a decodable BlockHandle.
        let mut bb = BlockBuilder::new(opt.clone());
        bb.add(b"zzz", &[0xff]);
        let corrupt_index = block::Block::new(opt.cmp, bb.finish().unwrap()).unwrap();
        Arc::get_mut(&mut table).unwrap().indexblock = corrupt_index;

        assert!(next_entry(&table, b"abc").is_err());
    }

    #[test]
    fn test_table_open_file_shorter_than_footer() {
        use crate::util::error::ErrorKind;

        for len in [0, 1, 10, crate::table::format::FULL_FOOTER_LENGTH - 1] {
            match Table::new_raw(
                FileNum::of(1),
                options::for_test(),
                wrap_buffer(vec![0; len]),
                len,
            ) {
                Err(e) => assert_eq!(e.kind(), ErrorKind::Corruption, "len {len}"),
                Ok(_) => panic!("opened a {len}-byte table"),
            }
        }
    }

    #[test]
    fn test_table_iterator_fwd_bwd() {
        let (src, size) = build_table(&build_data());
        let data = build_data();

        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();
        let mut i = 0;

        while let Some((k, v)) = iter.next() {
            assert_eq!(
                (data[i].0.as_bytes(), data[i].1.as_bytes()),
                (k.as_ref(), v.as_ref())
            );
            i += 1;
        }

        assert_eq!(i, data.len());
        assert!(!iter.valid());

        // Having run off the end, the iterator stays there until reset.
        assert!(iter.next().is_none());
        iter.reset();

        // Go forward again, to last entry.
        while let Some((key, _)) = iter.next() {
            if key.as_slice() == b"zzz" {
                break;
            }
        }

        assert!(iter.valid());
        // backwards count
        let mut j = 0;

        while iter.prev() {
            if let Some((k, v)) = iter.current() {
                j += 1;
                assert_eq!(
                    (
                        data[data.len() - 1 - j].0.as_bytes(),
                        data[data.len() - 1 - j].1.as_bytes()
                    ),
                    (k.as_ref(), v.as_ref())
                );
            } else {
                break;
            }
        }

        // expecting 7 - 1, because the last entry that the iterator stopped on is the last entry
        // in the table; that is, it needs to go back over 6 entries.
        assert_eq!(j, 6);
    }

    /// Without a filter policy a table gets no filter block and an empty metaindex block, as in
    /// LevelDB, and a reader without one ignores the filter block of a table that has one.
    #[test]
    fn test_table_without_filter_policy() {
        let mut opt = options::for_test();
        opt.filter_policy = None;
        let mut src = Vec::new();
        {
            let mut b = TableBuilder::new_raw(opt.clone(), &mut src);
            for (k, v) in build_data() {
                b.add(k.as_bytes(), v.as_bytes()).unwrap();
            }
            b.finish().unwrap();
        }
        let size = src.len();
        let footer = read_footer(&src, size).unwrap();
        let metaindex = table_block::read_table_block(
            Comparator::Bytewise,
            &opt.compressor_list,
            true,
            &src,
            &footer.meta_index,
            size,
        )
        .unwrap();
        assert!(metaindex.iter().next().is_none());

        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        assert!(table.filters.is_none());
        for (k, v) in build_data() {
            let got = next_entry(&table, k.as_bytes()).unwrap();
            assert_eq!(got, Some((k.as_bytes().to_vec(), v.as_bytes().to_vec())));
        }

        let (src, size) = build_table(&build_data());
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
        assert!(table.filters.is_none());
        assert!(next_entry(&table, b"abc").unwrap().is_some());
    }

    /// Iterators share their table instead of copying it.
    #[test]
    fn test_table_iterators_share_the_table() {
        let (src, size) = build_table(&build_data());
        let opt = options::for_test();
        let table = Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src), size).unwrap();
        let iters = [table.iter(), table.verifying_iter(), table.salvage_iter()];
        assert_eq!(Arc::strong_count(&table), 1 + iters.len());
    }

    #[test]
    fn test_table_iterator_filter() {
        let (src, size) = build_table(&build_data());

        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        assert!(table.filters.is_some());
        let filter_reader = table.filters.clone().unwrap();
        let mut iter = table.iter();
        while let Some((k, _)) = iter.next() {
            assert!(filter_reader.key_may_match(iter.current_block_off, &k));
            assert!(!filter_reader.key_may_match(iter.current_block_off, b"somerandomkey"));
        }
    }

    // A table written with one filter policy and opened with another must not hand the other
    // policy's filter block to the configured one. "aaa.reject-all" sorts before the bloom
    // policy's name, so a metaindex seek for it lands on the bloom filter's entry.
    #[test]
    fn test_table_ignores_filter_of_other_policy() {
        struct RejectAll;
        impl filter::FilterPolicy for RejectAll {
            fn name(&self) -> &'static str {
                "aaa.reject-all"
            }
            fn create_filter(&self, _: &[&[u8]], _: &mut Vec<u8>) {}
            fn key_may_match(&self, _: &[u8], _: &[u8]) -> bool {
                false
            }
        }

        let (src, size) = build_table(&build_data());
        let mut opt = options::for_test();
        opt.filter_policy = Some(Arc::new(RejectAll));
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();

        assert!(table.filters.is_none());
        assert_eq!(
            next_entry(&table, b"abc").unwrap(),
            Some((b"abc".to_vec(), b"def".to_vec()))
        );
    }

    #[test]
    fn test_table_iterator_state_behavior() {
        let (src, size) = build_table(&build_data());

        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();

        // behavior test

        // See comment on valid()
        assert!(!iter.valid());
        assert!(iter.current().is_none());
        assert!(!iter.prev());

        assert!(iter.advance());
        let first = iter.current();
        assert!(iter.valid());
        assert!(iter.current().is_some());

        assert!(iter.advance());
        assert!(iter.prev());
        assert!(iter.valid());

        iter.reset();
        assert!(!iter.valid());
        assert!(iter.current().is_none());
        assert_eq!(first, iter.next());
    }

    #[test]
    fn test_table_iterator_behavior_standard() {
        let mut data = build_data();
        data.truncate(4);
        let (src, size) = build_table(&data);
        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        test_iterator_properties(table.iter());
    }

    #[test]
    fn test_table_iterator_values() {
        let (src, size) = build_table(&build_data());
        let data = build_data();

        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();
        let mut i = 0;

        iter.next();
        iter.next();

        // Go back to previous entry, check, go forward two entries, repeat
        // Verifies that prev/next works well.
        loop {
            iter.prev();

            if let Some((k, v)) = iter.current() {
                assert_eq!(
                    (data[i].0.as_bytes(), data[i].1.as_bytes()),
                    (k.as_ref(), v.as_ref())
                );
            } else {
                break;
            }

            i += 1;
            if iter.next().is_none() || iter.next().is_none() {
                break;
            }
        }

        // Skipping the last value because the second next() above will break the loop
        assert_eq!(i, 6);
    }

    #[test]
    fn test_table_iterator_seek() {
        let (src, size) = build_table(&build_data());

        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();

        iter.seek(b"bcd");
        assert!(iter.valid());
        assert_eq!(iter.current(), Some((b"bcd".to_vec(), b"asa".to_vec())));
        iter.seek(b"abc");
        assert!(iter.valid());
        assert_eq!(iter.current(), Some((b"abc".to_vec(), b"def".to_vec())));

        // Seek-past-last invalidates.
        iter.seek("{{{".as_bytes());
        assert!(!iter.valid());
        iter.seek(b"bbb");
        assert!(iter.valid());
    }

    // A target after a block's last key but not after its (shortened) index separator selects
    // that block, yet its successor is the first key of the next block.
    #[test]
    fn test_table_iterator_seek_past_block_end() {
        let (src, size) = build_table(&build_data());
        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();

        // Block 1 ends with "bcd", block 2 with "xzz".
        iter.seek(b"bcde");
        assert_eq!(iter.current().map(|(k, _)| k), Some(b"bsr".to_vec()));
        iter.seek(b"xzzz");
        assert_eq!(iter.current().map(|(k, _)| k), Some(b"zzz".to_vec()));
    }

    fn assert_stopped(iter: &TableIterator) {
        assert!(!iter.valid());
        assert_corruption(iter);
    }

    fn assert_corruption(iter: &TableIterator) {
        let e = iter
            .status()
            .expect_err("an unreadable block must be reported");
        assert_eq!(e.kind(), error::ErrorKind::Corruption, "{e}");
    }

    // An unreadable data block stops iteration with an error instead of being skipped: a caller
    // must be able to tell a table it read completely from one it did not.
    #[test]
    fn test_table_iterator_stops_at_unreadable_block() {
        // build_data() makes three data blocks; the second one holds "bsr".."xzz".
        let (src, size) = build_table_with_corrupt_block(1);
        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

        let mut iter = table.iter();
        let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
        assert_eq!(keys, vec![&b"abc"[..], b"abd", b"bcd"]);
        assert_stopped(&iter);

        // The error is sticky: restarting or seeking around the bad block does not hide it.
        iter.seek_to_first();
        assert_stopped(&iter);
        iter.seek(b"zzz");
        assert_stopped(&iter);
        iter.seek_to_last();
        assert_stopped(&iter);

        // Seeking into the bad block stops there too.
        let mut iter = table.iter();
        iter.seek(b"bsr");
        assert_stopped(&iter);

        // A seek that never touches it is fine.
        let mut iter = table.iter();
        iter.seek(b"abd");
        assert_eq!(iter.current().unwrap().0, b"abd");
        assert!(iter.status().is_ok());
    }

    #[test]
    fn test_table_iterator_backward_stops_at_unreadable_block() {
        let (src, size) = build_table_with_corrupt_block(1);
        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

        let mut iter = table.iter();
        iter.seek_to_last();
        assert_eq!(iter.current().unwrap().0, b"zzz");
        assert!(!iter.prev());
        assert_stopped(&iter);

        // The last data block holds only "zzz".
        let (src, size) = build_table_with_corrupt_block(2);
        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

        let mut iter = table.iter();
        iter.seek_to_last();
        assert_stopped(&iter);
    }

    #[test]
    fn test_table_verifying_iter_checks_checksums() {
        let (src, size) = build_table_with_corrupt_block(1);
        let mut opt = options::for_test();
        opt.verify_checksums = false;
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();

        let mut iter = table.verifying_iter();
        while iter.advance() {}
        let e = iter.status().unwrap_err();
        assert!(e.message().contains("checksum"), "{e}");
    }

    // A salvaging iterator steps over an unreadable block in either direction but reports it.
    #[test]
    fn test_table_salvage_iter_skips_unreadable_block() {
        let (src, size) = build_table_with_corrupt_block(1);
        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

        let mut iter = table.salvage_iter();
        let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
        assert_eq!(keys, vec![&b"abc"[..], b"abd", b"bcd", b"zzz"]);
        assert_corruption(&iter);

        let mut iter = table.salvage_iter();
        iter.seek_to_last();
        let mut keys = vec![iter.current().unwrap().0];
        while iter.prev() {
            keys.push(iter.current().unwrap().0);
        }
        assert_eq!(keys, vec![&b"zzz"[..], b"bcd", b"abd", b"abc"]);
        assert_corruption(&iter);
    }

    // A data block that passes its checksum but holds a corrupt entry stops the iterator like an
    // unreadable one.
    #[test]
    fn test_table_iterator_stops_at_bad_entry() {
        let mut opt = options::for_test();
        opt.block_restart_interval = 2;
        opt.block_size = 32;
        opt.compressor = None;
        opt.verify_checksums = false;
        let mut src = Vec::new();
        {
            let mut b = TableBuilder::new_raw(opt.clone(), &mut src);
            for (k, v) in build_data() {
                b.add(k.as_bytes(), v.as_bytes()).unwrap();
            }
            b.finish().unwrap();
        }
        let size = src.len();
        let table =
            Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src.clone()), size).unwrap();
        let (handle, _) = BlockHandle::decode(&table.indexblock.iter().next().unwrap().1).unwrap();
        // The first entry's key length now runs past the block's data region.
        src[ix(handle.offset()) + 1] = 0x7f;

        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();
        assert!(!iter.advance());
        let e = iter.status().unwrap_err();
        assert!(e.message().contains("bad entry in block"), "{e}");
        assert!(next_entry(&table, b"abc").is_err());
    }

    /// Without a filter policy the metaindex block is not read, as in LevelDB, so a damaged one
    /// cannot fail the open; with a policy it only costs the table its filter.
    #[test]
    fn test_table_with_unreadable_metaindex() {
        let (mut src, size) = build_table(&build_data());
        let meta = read_footer(&src, size).unwrap().meta_index;
        src[ix(meta.offset())] ^= 0x01;

        for filter_policy in [None, options::for_test().filter_policy] {
            let opt = Options {
                filter_policy,
                ..options::for_test()
            };
            assert!(opt.verify_checksums);
            let table =
                Table::new_raw(FileNum::of(1), opt, wrap_buffer(src.clone()), size).unwrap();
            assert!(table.filters.is_none());
            for (k, v) in build_data() {
                let got = next_entry(&table, k.as_bytes()).unwrap();
                assert_eq!(got, Some((k.as_bytes().to_vec(), v.as_bytes().to_vec())));
            }
        }
    }

    /// As in LevelDB, a metaindex block that cannot be parsed only costs the table its filter.
    #[test]
    fn test_table_with_unparsable_metaindex_has_no_filter() {
        let mut opt = options::for_test();
        opt.compressor = None;
        opt.verify_checksums = false;
        let mut src = Vec::new();
        {
            let mut b = TableBuilder::new_raw(opt.clone(), &mut src);
            for (k, v) in build_data() {
                b.add(k.as_bytes(), v.as_bytes()).unwrap();
            }
            b.finish().unwrap();
        }
        let size = src.len();
        let meta = read_footer(&src, size).unwrap().meta_index;
        let count_off = ix(meta.offset() + meta.size()) - 4;
        src[count_off..count_off + 4].copy_from_slice(&u32::MAX.to_le_bytes());

        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
        assert!(table.filters.is_none());
        for (k, v) in build_data() {
            let got = next_entry(&table, k.as_bytes()).unwrap();
            assert_eq!(got, Some((k.as_bytes().to_vec(), v.as_bytes().to_vec())));
        }
    }

    /// A data block whose restart array is corrupt fails to read.
    #[test]
    fn test_table_rejects_block_with_bad_restarts() {
        let mut opt = options::for_test();
        opt.block_size = 32;
        opt.verify_checksums = false;
        let (mut src, size) = build_table(&build_data());
        let table =
            Table::new_raw(FileNum::of(1), opt.clone(), wrap_buffer(src.clone()), size).unwrap();
        let (handle, _) = BlockHandle::decode(&table.indexblock.iter().next().unwrap().1).unwrap();
        // The block is stored uncompressed (see `first_data_block_type`); claim more restart
        // points than it can hold.
        let count_off = ix(handle.offset() + handle.size()) - 4;
        src[count_off..count_off + 4].copy_from_slice(&u32::MAX.to_le_bytes());

        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();
        assert!(!iter.advance());
        let e = iter.status().unwrap_err();
        assert_eq!(e.kind(), error::ErrorKind::Corruption);
        assert!(e.message().contains("bad block contents"), "{e}");
        assert!(next_entry(&table, b"abc").is_err());
    }

    #[test]
    fn test_table_get() {
        let (src, size) = build_table(&build_data());

        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        let table2 = table.clone();

        let mut iter = table.iter();
        // Test that all of the table's entries are reachable via get()
        for (k, v) in LdbIteratorIter::wrap(&mut iter) {
            let r = next_entry(&table2, &k);
            assert_eq!(Ok(Some((k, v))), r);
        }

        // test that filters work and don't return anything at all.
        assert!(next_entry(&table, b"aaa").unwrap().is_none());
        assert!(next_entry(&table, b"aaaa").unwrap().is_none());
        assert!(next_entry(&table, b"aa").unwrap().is_none());
        assert!(next_entry(&table, b"abcd").unwrap().is_none());
        assert!(next_entry(&table, b"abb").unwrap().is_none());
        assert!(next_entry(&table, b"zzy").unwrap().is_none());
        assert!(next_entry(&table, b"zz1").unwrap().is_none());
        assert!(next_entry(&table, "zz{".as_bytes()).unwrap().is_none());
    }

    // This test verifies that the table and filters work with internal keys. This means:
    // The table contains keys in InternalKey format and it uses a filter wrapped by
    // InternalFilterPolicy.
    // All the other tests use raw keys that don't have any internal structure; this is fine in
    // general, but here we want to see that the other infrastructure works too.
    #[test]
    fn test_table_internal_keys() {
        use crate::util::key_types::LookupKey;

        let (src, size) = build_internal_table();

        let table =
            Table::new(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();
        let filter_reader = table.filters.clone().unwrap();

        // Check that we're actually using internal keys
        let mut iter = table.iter();
        for (k, v) in LdbIteratorIter::wrap(&mut iter) {
            assert_eq!(k.len(), 3 + 8);
            assert_eq!(next_entry(&table, &k).unwrap(), Some((k, v)));
        }

        assert!(
            next_entry(
                &table,
                LookupKey::new(b"abc", SequenceNumber::of(1000))
                    .internal_key()
                    .as_bytes()
            )
            .unwrap()
            .is_some()
        );

        let mut iter = table.iter();

        while let Some((k, _)) = iter.next() {
            let lk = LookupKey::new(&k, SequenceNumber::of(123));
            let userkey = lk.user_key();

            assert!(filter_reader.key_may_match(iter.current_block_off, userkey.as_bytes()));
            assert!(!filter_reader.key_may_match(iter.current_block_off, b"somerandomkey"));
        }
    }

    #[test]
    fn test_table_reader_checksum() {
        let (mut src, size) = build_table(&build_data());

        src[10] += 1;

        let table =
            Table::new_raw(FileNum::of(1), options::for_test(), wrap_buffer(src), size).unwrap();

        assert!(table.filters.is_some());
        assert_eq!(table.filters.as_ref().unwrap().num(), 1);

        // The first block fails its checksum, so the iterator stops before yielding anything.
        let mut iter = table.iter();
        assert_eq!(LdbIteratorIter::wrap(&mut iter).count(), 0);
        assert_stopped(&iter);
    }

    // verify_checksums (true by default) must detect a corrupted block; turning it off must skip
    // the CRC check and read the (corrupted) block without raising Corruption. See the docs on
    // Options::verify_checksums for the default-safety rationale.
    #[test]
    fn test_read_table_block_verify_checksums_gate() {
        use crate::util::error::ErrorKind;

        let (mut src, size) = build_table(&build_data());

        // Decode the footer so we have a real BlockHandle to a stored block (the index block).
        let footer = read_footer(&src, size).unwrap();
        let index_handle = footer.index;

        // Corrupt the stored CRC trailer of the index block. The trailer sits right after the
        // block data and its 1-byte compression flag. Corrupting only the checksum (not the data)
        // isolates the verify_checksums gate: the block still decompresses fine, but the CRC will
        // no longer match.
        let cksum_off = ix(index_handle.offset() + index_handle.size())
            + crate::table::format::TABLE_BLOCK_COMPRESS_LEN;
        src[cksum_off] = src[cksum_off].wrapping_add(1);

        // With verify_checksums = true, the corruption is detected.
        let mut opt_verify = options::for_test();
        assert!(opt_verify.verify_checksums);
        opt_verify.compressor = Some(compressor::SnappyCompressor::ID);
        let res = table_block::read_table_block(
            opt_verify.cmp,
            &opt_verify.compressor_list,
            true,
            &src,
            &index_handle,
            size,
        );
        match res {
            Err(s) => assert_eq!(s.kind(), ErrorKind::Corruption),
            Ok(_) => panic!("expected Corruption with verify_checksums enabled"),
        }

        // With verify_checksums = false, the CRC check is skipped and the block is returned.
        let mut opt_noverify = options::for_test();
        opt_noverify.verify_checksums = false;
        opt_noverify.compressor = Some(compressor::SnappyCompressor::ID);
        let res = table_block::read_table_block(
            opt_noverify.cmp,
            &opt_noverify.compressor_list,
            false,
            &src,
            &index_handle,
            size,
        );
        assert!(
            res.is_ok(),
            "with verify_checksums disabled the corrupted block must still be read: {:?}",
            res.err()
        );
    }

    // The filter block is checksummed like every other block. A corrupt one is ignored rather than
    // failing the table, since the filter is only an optimisation.
    #[test]
    fn test_table_filter_block_checksum_verified() {
        let (mut src, size) = build_table(&build_data());
        // The filter block is written right before the metaindex block; its last byte (base_lg)
        // precedes the 5-byte block trailer.
        let footer = read_footer(&src, size).unwrap();
        let base_lg_off = ix(footer.meta_index.offset())
            - crate::table::format::TABLE_BLOCK_COMPRESS_LEN
            - crate::table::format::TABLE_BLOCK_CKSUM_LEN
            - 1;
        src[base_lg_off] = 0xff;

        let opt = options::for_test();
        assert!(opt.verify_checksums);
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src.clone()), size).unwrap();
        assert!(table.filters.is_none());
        assert!(next_entry(&table, b"abc").unwrap().is_some());

        let mut opt = options::for_test();
        opt.verify_checksums = false;
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src), size).unwrap();
        assert!(next_entry(&table, b"abc").unwrap().is_some());
    }

    // Like LevelDB, every index entry is a restart point, whatever the data blocks' restart
    // interval.
    #[test]
    fn test_table_index_block_restart_interval() {
        use integer_encoding::FixedInt;

        let mut opt = options::for_test();
        opt.block_size = 100;
        opt.block_restart_interval = 16;
        opt.compressor = None;
        let mut d = Vec::new();
        {
            let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
            for i in 0..40 {
                b.add(format!("key{i:04}").as_bytes(), &[b'v'; 50]).unwrap();
            }
            b.finish().unwrap();
        }
        let size = d.len();
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();

        let index = table.indexblock.contents();
        let num_restarts = u32::decode_fixed(&index[index.len() - 4..]).unwrap() as usize;
        let mut iter = table.indexblock.iter();
        let mut num_entries = 0;
        while iter.advance() {
            num_entries += 1;
        }
        assert!(num_entries > 16);
        assert_eq!(num_restarts, num_entries);
    }

    /// Returns the compression-type byte (the trailer type id) of the FIRST data block in a
    /// serialized table. The first data block starts at offset 0; its [data] length is the size
    /// recorded in the `BlockHandle` stored as the first entry of the index block, and the trailer
    /// type byte immediately follows that data.
    fn first_data_block_type(src: &[u8]) -> u8 {
        let footer = read_footer(src, src.len()).unwrap();
        // The index block here is stored uncompressed by these tests, so read it raw via the
        // (NoneCompression-aware) block reader.
        let opt = options::for_test();
        let ix_block = table_block::read_table_block(
            opt.cmp,
            &opt.compressor_list,
            true,
            src,
            &footer.index,
            src.len(),
        )
        .unwrap();
        let mut it = ix_block.iter();
        it.advance();
        let (_, val) = it.current().unwrap();
        let (data_handle, _) = BlockHandle::decode(&val).unwrap();
        src[ix(data_handle.offset() + data_handle.size())]
    }

    /// A table whose single data block is incompressible must fall back to storing the block
    /// uncompressed (`NoCompression`, id 0) rather than bloating it with a 12.5%-threshold check on
    /// the compressed size. The table must still read back.
    #[test]
    fn test_incompressible_block_falls_back_to_nocompression() {
        // Pseudo-random, incompressible payload via a simple LCG (keeps the test self-contained).
        // The LCG's low bits have poor entropy, so use the high byte of each draw, which is good
        // enough that snappy cannot shrink the block past the 12.5% threshold.
        let mut state: u32 = 0x1234_5678;
        let mut next_byte = move || {
            state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (state >> 24) as u8
        };

        let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for _ in 0..256 {
            let key: Vec<u8> = (0..12).map(|_| next_byte()).collect();
            let val: Vec<u8> = (0..64).map(|_| next_byte()).collect();
            entries.push((key, val));
        }
        entries.sort();
        entries.dedup_by(|a, b| a.0 == b.0);

        let mut d = Vec::new();
        let mut opt = options::for_test();
        opt.compressor = Some(compressor::SnappyCompressor::ID);
        opt.block_size = 1 << 20; // one big data block
        {
            let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
            for (k, v) in &entries {
                b.add(k, v).unwrap();
            }
            b.finish().unwrap();
        }

        // Fallback kicked in: the first data block's trailer type is NoCompression.
        assert_eq!(
            first_data_block_type(&d),
            crate::util::compressor::NO_COMPRESSION,
            "incompressible block should be stored uncompressed"
        );

        // Reads back correctly through the full reader.
        let size = d.len();
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();
        for (k, v) in &entries {
            let got = next_entry(&table, k).unwrap();
            assert_eq!(got.map(|(_, val)| val), Some(v.clone()));
        }
    }

    /// Regression: a highly compressible data block compresses past the 12.5% threshold and must
    /// stay stored with the (snappy) compressor's type id, not be downgraded to `NoCompression`.
    #[test]
    fn test_compressible_block_stays_compressed() {
        let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let val = vec![b'a'; 200]; // very compressible
        for i in 0..256u32 {
            entries.push((format!("key{i:08}").into_bytes(), val.clone()));
        }

        let mut d = Vec::new();
        let mut opt = options::for_test();
        opt.compressor = Some(compressor::SnappyCompressor::ID);
        opt.block_size = 1 << 20;
        {
            let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
            for (k, v) in &entries {
                b.add(k, v).unwrap();
            }
            b.finish().unwrap();
        }

        let ty = first_data_block_type(&d);
        assert_eq!(
            ty,
            compressor::SnappyCompressor::ID.get(),
            "compressible block should stay snappy-compressed"
        );
        assert_ne!(ty, crate::util::compressor::NO_COMPRESSION);

        let size = d.len();
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();
        for (k, v) in &entries {
            let got = next_entry(&table, k).unwrap();
            assert_eq!(got.map(|(_, val)| val), Some(v.clone()));
        }
    }

    // Builds a Table from random key/value data and checks forward scan, backward scan, and 200
    // randomized Next/SeekToFirst/Seek/Prev/SeekToLast-equivalent operations against a `BTreeMap`
    // model, across several block sizes and dataset sizes. Table-construction variants of this
    // same harness at the memtable/DB level overlap existing coverage elsewhere in this crate and
    // are skipped here.
    #[test]
    fn test_cpp_port_table_randomized_model() {
        use crate::rand::rngs::StdRng;
        use crate::rand::{Rng, SeedableRng};
        use crate::util::test_util::test_iterator_matches_model;
        use std::collections::BTreeMap;

        let mut rnd = StdRng::seed_from_u64(0x0007_ab1e_2b1e);

        for &block_size in &[32usize, 256] {
            for &num_entries in &[0usize, 1, 3, 10, 50, 200] {
                let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
                for _ in 0..num_entries {
                    let klen = 1 + (rnd.next_u32() % 8) as usize;
                    let vlen = (rnd.next_u32() % 20) as usize;
                    let key: Vec<u8> = (0..klen)
                        .map(|_| b'a' + (rnd.next_u32() % 4) as u8)
                        .collect();
                    let val: Vec<u8> = (0..vlen).map(|_| rnd.next_u32().to_le_bytes()[0]).collect();
                    model.insert(key, val);
                }

                let mut opt = options::for_test();
                opt.block_size = block_size;
                opt.compressor = None;

                let mut d = Vec::new();
                {
                    let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
                    for (k, v) in &model {
                        b.add(k, v).unwrap();
                    }
                    b.finish().unwrap();
                }
                let size = d.len();
                let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(d), size).unwrap();

                test_iterator_matches_model(&model, || table.iter(), &mut rnd);
            }
        }
    }

    fn drive_open(
        src: &[u8],
        mut open: TableOpen,
        fail_read: Option<usize>,
    ) -> (
        Vec<crate::table::table_block::ReadRequest>,
        Result<TableMeta>,
    ) {
        let mut requests = Vec::new();
        loop {
            let request = open.request();
            let data = if fail_read == Some(requests.len()) {
                Err(Error::new(error::ErrorKind::Io, "injected"))
            } else {
                let start = usize::try_from(request.offset).unwrap();
                Ok(src[start..start + request.len].to_vec())
            };
            requests.push(request);
            match open.supply(data) {
                Ok(Opening::Pending(next)) => open = next,
                Ok(Opening::Done(meta)) => return (requests, Ok(meta)),
                Err(e) => return (requests, Err(e)),
            }
        }
    }

    fn filtered_options() -> Options {
        let mut opt = options::for_test();
        opt.filter_policy = Some(Arc::new(BloomPolicy::new(10)));
        opt
    }

    #[test]
    fn test_table_open_reads_the_tail_once_when_every_block_lies_inside_it() {
        let (src, size) = build_table(&build_data());
        let open = TableOpen::start(filtered_options(), size).unwrap();
        let (requests, meta) = drive_open(&src, open, None);
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].offset, 0);
        assert_eq!(requests[0].len, size);
        assert!(meta.unwrap().filters.is_some());
    }

    #[test]
    fn test_table_open_falls_back_to_staged_reads_for_blocks_outside_the_tail() {
        let (src, size) = build_table(&build_data());
        let footer_len = crate::table::format::FULL_FOOTER_LENGTH;
        let open = TableOpen::start_with_tail(filtered_options().into(), size, footer_len).unwrap();
        let (requests, meta) = drive_open(&src, open, None);
        assert_eq!(requests.len(), 4);
        assert_eq!(requests[0].offset, (size - footer_len) as u64);
        assert!(meta.unwrap().filters.is_some());
    }

    #[test]
    fn test_table_open_with_a_partial_tail_reads_only_the_blocks_outside_it() {
        let (src, size) = build_table(&build_data());
        let footer_len = crate::table::format::FULL_FOOTER_LENGTH;
        let full = drive_open(
            &src,
            TableOpen::start_with_tail(filtered_options().into(), size, footer_len).unwrap(),
            None,
        )
        .0;
        let tail_len = size - usize::try_from(full[1].offset).unwrap();
        let open = TableOpen::start_with_tail(filtered_options().into(), size, tail_len).unwrap();
        let (requests, meta) = drive_open(&src, open, None);
        assert!(requests.len() < 4);
        assert!(meta.unwrap().filters.is_some());
    }

    #[test]
    fn test_table_open_with_a_corrupt_footer_is_corruption() {
        let (mut src, size) = build_table(&build_data());
        let last = src.len() - 1;
        src[last] ^= 0xff;
        let open = TableOpen::start(filtered_options(), size).unwrap();
        let (_, result) = drive_open(&src, open, None);
        assert_eq!(
            result.err().map(|e| e.kind()),
            Some(error::ErrorKind::Corruption)
        );
    }

    #[test]
    fn test_table_open_index_failure_is_fatal_but_filter_failure_is_not() {
        let (src, size) = build_table(&build_data());
        let footer_len = crate::table::format::FULL_FOOTER_LENGTH;
        let run = |fail_read: usize| {
            let open =
                TableOpen::start_with_tail(filtered_options().into(), size, footer_len).unwrap();
            drive_open(&src, open, Some(fail_read)).1
        };
        assert!(run(0).is_err());
        assert!(run(1).is_err());
        assert!(run(2).unwrap().filters.is_none());
        assert!(run(3).unwrap().filters.is_none());
    }

    #[test]
    fn test_lookup_by_plan_and_decode_matches_get_with() {
        let data = build_data();
        let (src, size) = build_table(&data);
        let opt = options::for_test();
        let table = Table::new_raw(FileNum::of(1), opt, wrap_buffer(src.clone()), size).unwrap();

        let keys = data.iter().map(|(k, _)| k.as_bytes().to_vec()).chain([
            b"zzz".to_vec(),
            b"".to_vec(),
            b"abd".to_vec(),
        ]);
        for key in keys {
            let expected = table
                .get_with(&key, |k, v| Some((k.to_vec(), v.to_vec())))
                .unwrap();

            let actual = match table.locate_block(&key).unwrap() {
                None => None,
                Some(handle) => {
                    let request = table.plan_block(&handle).unwrap();
                    let start = usize::try_from(request.offset).unwrap();
                    let bytes = src[start..start + request.len].to_vec();
                    let block = table.decode_block(request, bytes, true).unwrap();
                    table
                        .get_in_block(&block, &key, |k, v| Some((k.to_vec(), v.to_vec())))
                        .unwrap()
                }
            };
            assert_eq!(actual, expected, "key {key:?}");
        }
    }

    fn settle(it: &mut TableIterator, mut poll: Poll) -> usize {
        let mut needs = 0;
        while let Err(need) = poll {
            needs += 1;
            let supplied = it.resolve(&need);
            poll = it.supply(supplied);
        }
        needs
    }

    type Entries = Vec<(Vec<u8>, Vec<u8>)>;

    fn collect_entries(it: &mut TableIterator, backward: bool) -> (Entries, usize) {
        let mut out = Vec::new();
        let mut needs = 0;
        let poll = if backward {
            it.poll_seek_to_last()
        } else {
            it.poll_advance()
        };
        needs += settle(it, poll);
        while let Some(entry) = it.current() {
            out.push(entry);
            let poll = if backward {
                it.poll_prev()
            } else {
                it.poll_advance()
            };
            needs += settle(it, poll);
        }
        (out, needs)
    }

    #[test]
    fn test_table_iterator_polling_matches_blocking() {
        let data = build_data();
        let (src, size) = build_table(&data);
        let new_table = || {
            Table::new_raw(
                FileNum::of(1),
                options::for_test(),
                wrap_buffer(src.clone()),
                size,
            )
            .unwrap()
        };

        let blocking = new_table();
        let mut expected = Vec::new();
        let mut it = blocking.iter();
        while it.advance() {
            expected.push(it.current().unwrap());
        }
        assert_ne!(expected, Entries::new());

        let polled = new_table();
        let (forward, needs) = collect_entries(&mut polled.iter(), false);
        assert_eq!(forward, expected);
        assert!(needs > 0);

        let (mut backward, _) = collect_entries(&mut new_table().iter(), true);
        backward.reverse();
        assert_eq!(backward, expected);

        for (key, _) in &expected {
            let mut a = blocking.iter();
            a.seek(key);
            let mut b = new_table().iter();
            let poll = b.poll_seek(key);
            settle(&mut b, poll);
            assert_eq!(a.current(), b.current(), "seek {key:?}");
        }
    }
}
