use crate::env::RandomAccess;
use crate::options::Options;
use crate::table::block::{Block, BlockIter};
use crate::table::blockhandle::BlockHandle;
use crate::table::filter;
use crate::table::filter_block::FilterBlockReader;
use crate::table::table_block;
use crate::table::table_builder::{self, Footer};
use crate::util::cache::{Cache, CacheId};
use crate::util::cmp::{DefaultCmp, InternalKeyCmp};
use crate::util::error::{self, err, Result, Status};
use crate::util::types::{current_key_val, LdbIterator};

use std::cmp::Ordering;
use std::sync::Arc;

/// Reads the table footer.
fn read_footer(f: &dyn RandomAccess, size: usize) -> Result<Footer> {
    let footer_len = table_builder::FULL_FOOTER_LENGTH;
    if size < footer_len {
        return err(
            error::StatusCode::Corruption,
            "file is too short to be an sstable",
        );
    }
    let mut buf = vec![0; footer_len];
    if f.read_at((size - footer_len) as u64, &mut buf)? != footer_len {
        return err(error::StatusCode::Corruption, "truncated table footer");
    }
    match Footer::decode(&buf) {
        Some(ok) => Ok(ok),
        None => err(
            error::StatusCode::Corruption,
            &format!("Couldn't decode damaged footer {:?}", &buf),
        ),
    }
}

/// How a [`TableIterator`] reads the table's data blocks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableReadOptions {
    /// Verify the checksum of every data block read from the file. Blocks served from the block
    /// cache are not re-verified.
    pub verify_checksums: bool,
    /// Step over data blocks that cannot be read instead of stopping at the first one, as
    /// LevelDB's TwoLevelIterator does; `status()` still reports the first error. Only meant for
    /// salvaging what is left of a damaged table.
    pub skip_unreadable_blocks: bool,
}

/// The block cache, shared by all tables of a database: blocks keyed by their table's id in the
/// cache and their offset in the table file.
pub type BlockCache = Cache<(CacheId, u64), Block>;

/// What `Table::read_filter_block` found.
///
/// A filter only lets reads skip data blocks, so, as in LevelDB's `Table::ReadMeta`, a table whose
/// filter cannot be read is used without one instead of failing. The metaindex and filter blocks'
/// checksums are still verified (per `verify_checksums`), so a corrupt filter cannot hide existing
/// keys.
enum FilterLoad {
    /// There is no filter policy, or the table has no filter block for it.
    Absent,
    Loaded(FilterBlockReader),
    /// The metaindex block, or the filter block it points to, cannot be read or parsed. The status
    /// names the block.
    Unreadable(Status),
}

/// A table reader. It is shared (`Arc`) by the table cache and by every iterator over it.
pub struct Table {
    file: Arc<dyn RandomAccess + Send + Sync>,
    file_size: usize,
    cache_id: CacheId,

    opt: Options,
    block_cache: Arc<BlockCache>,

    footer: Footer,
    indexblock: Block,
    filters: Option<FilterBlockReader>,
}

impl Table {
    /// Creates a new table reader operating on unformatted keys (i.e., UserKey).
    fn new_raw(
        opt: Options,
        block_cache: Arc<BlockCache>,
        file: Arc<dyn RandomAccess + Send + Sync>,
        size: usize,
    ) -> Result<Arc<Table>> {
        let footer = read_footer(&*file, size)?;
        let (compressors, verify) = (&opt.compressor_list, opt.verify_checksums);
        let indexblock = table_block::read_table_block(
            opt.cmp.clone(),
            compressors,
            verify,
            &*file,
            &footer.index,
            size,
        )?;
        let filter_block_reader =
            match Table::read_filter_block(&footer.meta_index, &*file, size, &opt) {
                FilterLoad::Absent => None,
                FilterLoad::Loaded(reader) => Some(reader),
                FilterLoad::Unreadable(e) => {
                    if let Some(log) = &opt.log {
                        log.log(&format!("Ignoring the table's filter: {}", e));
                    }
                    None
                }
            };
        let cache_id = block_cache.new_id();

        Ok(Arc::new(Table {
            file,
            file_size: size,
            cache_id,
            opt,
            block_cache,
            footer,
            filters: filter_block_reader,
            indexblock,
        }))
    }

    /// Reads the filter block of the configured filter policy, if there is one and the table has a
    /// filter block for it. The metaindex block at `meta_index` is only read if there is a policy.
    fn read_filter_block(
        meta_index: &BlockHandle,
        file: &dyn RandomAccess,
        file_size: usize,
        options: &Options,
    ) -> FilterLoad {
        let Some(policy) = &options.filter_policy else {
            return FilterLoad::Absent;
        };
        let (compressors, verify) = (&options.compressor_list, options.verify_checksums);
        // The metaindex block's keys are raw strings ("filter.<name>"), NOT internal keys, and
        // must always be compared bytewise regardless of the table's comparator. Reading it with
        // the table's InternalKeyCmp would strip the last 8 bytes as a fake tag and feed the rest
        // to the user comparator -- harmlessly wrong with DefaultCmp, but corrupting/panicking
        // with a custom comparator.
        let metaindex = match table_block::read_table_block(
            Arc::new(DefaultCmp),
            compressors,
            verify,
            file,
            meta_index,
            file_size,
        ) {
            Ok(metaindex) => metaindex,
            Err(e) => return FilterLoad::Unreadable(e.annotate("metaindex block")),
        };
        let filter_name = format!("filter.{}", policy.name()).into_bytes();

        let mut metaindexiter = metaindex.iter();
        metaindexiter.seek(&filter_name);

        // A table written with another filter policy has no entry for this one; the seek then
        // lands on some other meta block, which must not be used.
        let Some((_, val)) = current_key_val(&metaindexiter).filter(|(key, _)| *key == filter_name)
        else {
            return match metaindexiter.status() {
                Ok(()) => FilterLoad::Absent,
                Err(e) => FilterLoad::Unreadable(e.annotate("metaindex block")),
            };
        };
        match BlockHandle::decode(&val) {
            Some((location, _)) if location.size() == 0 => FilterLoad::Absent,
            Some((location, _)) => match table_block::read_filter_block(
                compressors,
                verify,
                policy.clone(),
                file,
                &location,
                file_size,
            ) {
                Ok(reader) => FilterLoad::Loaded(reader),
                Err(e) => FilterLoad::Unreadable(e.annotate("filter block")),
            },
            None => FilterLoad::Unreadable(Status::new(
                error::StatusCode::Corruption,
                "metaindex block: couldn't decode the filter block handle",
            )),
        }
    }

    /// Creates a new table reader operating on internal keys (i.e., InternalKey). This means that
    /// a different comparator (internal_key_cmp) and a different filter policy
    /// (InternalFilterPolicy) are used.
    pub fn new(
        mut opt: Options,
        block_cache: Arc<BlockCache>,
        file: Arc<dyn RandomAccess + Send + Sync>,
        size: usize,
    ) -> Result<Arc<Table>> {
        opt.cmp = Arc::new(InternalKeyCmp(opt.cmp.clone()));
        opt.filter_policy = opt
            .filter_policy
            .map(|policy| -> filter::SharedFilterPolicy {
                Arc::new(filter::InternalFilterPolicy::new(policy))
            });
        Table::new_raw(opt, block_cache, file, size)
    }

    /// Reads the block at `location` through the shared block cache. `verify_checksums` applies
    /// only if the block is not cached yet.
    fn read_block(&self, location: &BlockHandle, verify_checksums: bool) -> Result<Block> {
        let cachekey = (self.cache_id, location.offset());
        if let Some(block) = self.block_cache.get(&cachekey) {
            return Ok(block);
        }

        let b = table_block::read_table_block(
            self.opt.cmp.clone(),
            &self.opt.compressor_list,
            verify_checksums,
            &*self.file,
            location,
            self.file_size,
        )?;

        // The cached copy shares the block's contents. Charge the block its byte size.
        let charge = b.len();
        self.block_cache.insert(&cachekey, b.clone(), charge);

        Ok(b)
    }

    /// Returns the offset of the block that contains `key`.
    pub fn approx_offset_of(&self, key: &[u8]) -> usize {
        let mut iter = self.indexblock.iter();

        iter.seek(key);

        let offset = match current_key_val(&iter).and_then(|(_, val)| BlockHandle::decode(&val)) {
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
    pub fn get_with<R>(
        &self,
        key: &[u8],
        saver: impl FnOnce(&[u8], &[u8]) -> Option<R>,
    ) -> Result<Option<R>> {
        let mut index_iter = self.indexblock.iter();
        index_iter.seek(key);
        index_iter.status()?;

        // NOTE: must accept `key <= last_in_block`, not `key < last_in_block` strictly. An index
        // separator is only ever *shortened* opportunistically (table_builder.rs's
        // `find_shortest_sep`/`find_short_succ`); when the user key's short-successor can't be
        // made strictly shorter (e.g. single-byte/short last keys), the separator ends up EQUAL to
        // the block's actual last key. Requiring strict `<` here would silently drop those
        // legitimately-unshortened last keys as "not found". Reject only `Greater`, meaning the
        // sought key is past every index entry, which `current_key_val` already reports as `None`
        // via `index_iter.seek` finding nothing.
        let handle;
        if let Some((last_in_block, h)) = current_key_val(&index_iter) {
            if self.opt.cmp.cmp(key, &last_in_block) != Ordering::Greater {
                handle = match BlockHandle::decode(&h) {
                    Some((h, _)) => h,
                    None => {
                        return err(
                            error::StatusCode::Corruption,
                            &format!("Couldn't decode corrupt blockhandle {:?}", &h),
                        )
                    }
                };
            } else {
                return Ok(None);
            }
        } else {
            return Ok(None);
        }

        // found correct block.

        // Check bloom (or whatever) filter
        if let Some(filters) = &self.filters {
            if !filters.key_may_match(handle.offset(), key) {
                return Ok(None);
            }
        }

        // Read block (potentially from cache)
        let tb = self.read_block(&handle, self.opt.verify_checksums)?;
        let mut iter = tb.iter();

        iter.seek(key);
        iter.status()?;
        match iter.current_entry() {
            Some((k, v)) if self.opt.cmp.cmp(k, key) >= Ordering::Equal => Ok(saver(k, v)),
            _ => Ok(None),
        }
    }
}

/// This iterator is a "TwoLevelIterator"; it uses an index block in order to get an offset hint
/// into the data blocks.
pub struct TableIterator {
    // A TableIterator is independent of its table (on the syntax level -- it doesn't know its
    // Table's lifetime). This is mainly required by the dynamic iterators used everywhere, where a
    // lifetime makes things like returning an iterator from a function neigh-impossible.
    //
    // Instead, the iterator holds a reference-counted pointer to its table.
    table: Arc<Table>,
    read_opts: TableReadOptions,
    current_block: Option<BlockIter>,
    current_block_off: usize,
    index_block: BlockIter,
    /// The first error hit reading a data block. Unlike LevelDB's TwoLevelIterator, which records
    /// it but carries on with the next block, the iterator stops there for good (unless
    /// `read_opts.skip_unreadable_blocks`): the entries after it would otherwise be presented as if
    /// nothing were missing.
    err: Option<Status>,
}

impl TableIterator {
    // Skips to the entry referenced by the next entry in the index block.
    // This is called once a block has run out of entries.
    // Err means corruption or I/O error; Ok(true) means a new block was loaded; Ok(false) means
    // tht there's no more entries.
    fn skip_to_next_entry(&mut self) -> Result<bool> {
        if let Some((_key, val)) = self.index_block.next() {
            self.load_block(&val).map(|_| true)
        } else {
            Ok(false)
        }
    }

    // Load the block at `handle` into `self.current_block`
    fn load_block(&mut self, handle: &[u8]) -> Result<()> {
        let (new_block_handle, _) = match BlockHandle::decode(handle) {
            None => {
                return err(
                    error::StatusCode::Corruption,
                    "Couldn't decode corrupt block handle",
                )
            }
            Some(ok) => ok,
        };
        let block = self
            .table
            .read_block(&new_block_handle, self.read_opts.verify_checksums)?;

        self.current_block = Some(block.iter());
        // `read_block` checked that the block lies within the file.
        self.current_block_off = new_block_handle.offset() as usize;

        Ok(())
    }

    // Records `e` unless an earlier error is recorded already.
    fn save_error(&mut self, e: Status) {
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
    // SkipEmptyDataBlocksForward). The iterator is reset once the index is exhausted, and stops at
    // a block that cannot be read.
    fn skip_empty_blocks_forward(&mut self) {
        while !self.valid() {
            self.release_block();
            if self.stopped() {
                return;
            }
            match self.skip_to_next_entry() {
                Ok(true) => {
                    self.current_block.as_mut().unwrap().advance();
                }
                Ok(false) => {
                    self.reset();
                    return;
                }
                Err(e) => self.save_error(e),
            }
        }
    }

    // Moves to the last entry of the previous data block that has one (LevelDB's
    // SkipEmptyDataBlocksBackward). The iterator is reset once the start of the index is passed,
    // and stops at a block that cannot be read.
    fn skip_empty_blocks_backward(&mut self) {
        while !self.valid() {
            self.release_block();
            if self.stopped() {
                return;
            }
            if !self.index_block.prev() {
                self.reset();
                return;
            }
            self.load_current_block_at_last();
        }
    }

    // Loads the block the index iterator points at and positions it at its last entry.
    fn load_current_block_at_last(&mut self) {
        if let Some((_, handle)) = current_key_val(&self.index_block) {
            match self.load_block(&handle) {
                Ok(()) => self.current_block.as_mut().unwrap().seek_to_last(),
                Err(e) => self.save_error(e),
            }
        }
    }
}

impl LdbIterator for TableIterator {
    fn advance(&mut self) -> bool {
        if let Some(ref mut cb) = self.current_block {
            if cb.advance() {
                return true;
            }
        }
        self.skip_empty_blocks_forward();
        self.valid()
    }

    // A call to valid() after seeking is necessary to ensure that the seek worked (e.g., no error
    // while reading from disk)
    fn seek(&mut self, to: &[u8]) {
        if self.stopped() {
            return;
        }
        self.release_block();
        self.index_block.seek(to);

        // Seek past the last key.
        if !self.index_block.valid() {
            self.reset();
            return;
        }

        if let Some((_, handle)) = current_key_val(&self.index_block) {
            match self.load_block(&handle) {
                Ok(()) => self.current_block.as_mut().unwrap().seek(to),
                Err(e) => self.save_error(e),
            }
        }
        // `to` may sort after the block's last key but not after its index separator, in which
        // case its successor is the first entry of a following block.
        self.skip_empty_blocks_forward();
    }

    fn prev(&mut self) -> bool {
        let Some(ref mut cb) = self.current_block else {
            return false;
        };
        if cb.prev() {
            return true;
        }
        self.skip_empty_blocks_backward();
        self.valid()
    }

    fn reset(&mut self) {
        self.index_block.reset();
        self.release_block();
    }

    // This iterator is special in that it's valid even before the first call to advance(). It
    // behaves correctly, though.
    fn valid(&self) -> bool {
        self.current_block.is_some() && (self.current_block.as_ref().unwrap().valid())
    }

    fn current(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        if let Some(ref cb) = self.current_block {
            cb.current()
        } else {
            None
        }
    }

    fn seek_to_last(&mut self) {
        if self.stopped() {
            return;
        }
        self.release_block();
        self.index_block.seek_to_last();
        if !self.index_block.valid() {
            self.reset();
            return;
        }
        self.load_current_block_at_last();
        self.skip_empty_blocks_backward();
    }

    fn status(&self) -> Result<()> {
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
    use crate::util::compressor::CompressorId;
    use crate::util::key_types::LookupKey;
    use crate::util::test_util::{test_iterator_properties, LdbIteratorIter};
    use crate::util::types::{current_key_val, LdbIterator, SequenceNumber};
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
    fn build_table(data: Vec<(&'static str, &'static str)>) -> (Vec<u8>, usize) {
        let mut d = Vec::with_capacity(512);
        let mut opt = options::for_test();
        opt.block_restart_interval = 2;
        opt.block_size = 32;
        opt.compressor = Some(compressor::SnappyCompressor::ID);

        {
            // Uses the standard comparator in opt.
            let mut b = TableBuilder::new_raw(opt, &mut d);

            for &(k, v) in data.iter() {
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

            for (k, v) in data.iter() {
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

    fn wrap_buffer(src: Vec<u8>) -> Arc<dyn RandomAccess + Send + Sync> {
        Arc::new(src)
    }

    // Returns a table built by `build_table` with a byte flipped in its `n`th data block.
    fn build_table_with_corrupt_block(n: usize) -> (Vec<u8>, usize) {
        let (mut src, size) = build_table(build_data());
        let table = Table::new_raw(
            options::for_test(),
            Arc::new(Cache::new(128)),
            wrap_buffer(src.clone()),
            size,
        )
        .unwrap();
        let mut index = table.indexblock.iter();
        for _ in 0..=n {
            assert!(index.advance());
        }
        let (handle, _) = BlockHandle::decode(&current_key_val(&index).unwrap().1).unwrap();
        src[handle.offset() as usize] ^= 0xff;
        (src, size)
    }

    #[test]
    fn test_cpp_port_table_approximate_offset_of_plain() {
        let mut d = Vec::new();
        let mut opt = options::for_test();
        opt.block_size = 1024;
        opt.compressor = None;

        let data: Vec<(&[u8], Vec<u8>)> = vec![
            (&b"k01"[..], b"hello".to_vec()),
            (&b"k02"[..], b"hello2".to_vec()),
            (&b"k03"[..], vec![b'x'; 10000]),
            (&b"k04"[..], vec![b'x'; 200000]),
            (&b"k05"[..], vec![b'x'; 300000]),
            (&b"k06"[..], b"hello3".to_vec()),
            (&b"k07"[..], vec![b'x'; 100000]),
        ];
        {
            let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
            for (k, v) in &data {
                b.add(k, v).unwrap();
            }
            b.finish().unwrap();
        }
        let size = d.len();
        let bc = Arc::new(Cache::new(128));
        let table = Table::new_raw(opt, bc, wrap_buffer(d), size).unwrap();

        fn between(off: usize, low: usize, high: usize) {
            assert!(
                off >= low && off <= high,
                "offset {} not in [{}, {}]",
                off,
                low,
                high
            );
        }

        between(table.approx_offset_of(b"abc"), 0, 0);
        between(table.approx_offset_of(b"k01"), 0, 0);
        between(table.approx_offset_of(b"k01a"), 0, 0);
        between(table.approx_offset_of(b"k02"), 0, 0);
        between(table.approx_offset_of(b"k03"), 0, 0);
        between(table.approx_offset_of(b"k04"), 10000, 11000);
        between(table.approx_offset_of(b"k04a"), 210000, 211000);
        between(table.approx_offset_of(b"k05"), 210000, 211000);
        between(table.approx_offset_of(b"k06"), 510000, 511000);
        between(table.approx_offset_of(b"k07"), 510000, 511000);
        between(table.approx_offset_of(b"xyz"), 610000, 612000);
    }

    #[test]
    fn test_table_approximate_offset() {
        let (src, size) = build_table(build_data());
        let mut opt = options::for_test();
        let bc = Arc::new(Cache::new(128));
        opt.block_size = 32;
        let table = Table::new_raw(opt, bc, wrap_buffer(src), size).unwrap();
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
        let (src, size) = build_table(build_data());
        let bc = Arc::new(Cache::new(128));
        let mut opt = options::for_test();
        opt.block_size = 32;
        let mut table = Table::new_raw(opt.clone(), bc, wrap_buffer(src), size).unwrap();

        let mut bb = BlockBuilder::new(opt.clone());
        bb.add(b"zzz", &[0xff]);
        let corrupt_index = block::Block::new(opt.cmp, bb.finish()).unwrap();
        Arc::get_mut(&mut table).unwrap().indexblock = corrupt_index;

        // Must fall back to the metaindex offset rather than panicking on the corrupt handle.
        let fallback = table.footer.meta_index.offset() as usize;
        assert_eq!(table.approx_offset_of(b"abc"), fallback);
    }

    // Like `approx_offset_of` and `TableIterator::load_block`, `Table::get_with` must handle a
    // non-decodable index-block BlockHandle gracefully rather than panicking: a corrupt on-disk
    // index block whose entry value isn't a valid varint-encoded BlockHandle should surface as
    // `Result::Err(Corruption)`.
    #[test]
    fn test_table_get_corrupt_index_errors() {
        use crate::table::block_builder::BlockBuilder;

        let (src, size) = build_table(build_data());
        let bc = Arc::new(Cache::new(128));
        let mut opt = options::for_test();
        opt.block_size = 32;
        let mut table = Table::new_raw(opt.clone(), bc, wrap_buffer(src), size).unwrap();

        // Same corruption as `test_table_approx_offset_corrupt_index`: an index entry whose value
        // is an unterminated varint, i.e. not a decodable BlockHandle.
        let mut bb = BlockBuilder::new(opt.clone());
        bb.add(b"zzz", &[0xff]);
        let corrupt_index = block::Block::new(opt.cmp, bb.finish()).unwrap();
        Arc::get_mut(&mut table).unwrap().indexblock = corrupt_index;

        assert!(next_entry(&table, b"abc").is_err());
    }

    #[test]
    fn test_table_open_file_shorter_than_footer() {
        use crate::util::error::StatusCode;

        for len in [0, 1, 10, table_builder::FULL_FOOTER_LENGTH - 1] {
            let bc = Arc::new(Cache::new(128));
            match Table::new_raw(options::for_test(), bc, wrap_buffer(vec![0; len]), len) {
                Err(e) => assert_eq!(e.code, StatusCode::Corruption, "len {}", len),
                Ok(_) => panic!("opened a {}-byte table", len),
            }
        }
    }

    #[test]
    fn test_table_block_cache_use() {
        let (src, size) = build_table(build_data());
        let bc = Arc::new(Cache::new(128));
        let mut opt = options::for_test();
        opt.block_size = 32;

        {
            let table = Table::new_raw(opt.clone(), bc.clone(), wrap_buffer(src), size).unwrap();
            let mut iter = table.iter();

            // index/metaindex blocks are not cached. That'd be a waste of memory.
            assert_eq!(bc.count(), 0);
            iter.next();
            assert_eq!(bc.count(), 1);
            // This may fail if block parameters or data change. In that case, adapt it.
            iter.next();
            iter.next();
            iter.next();
            iter.next();
            assert_eq!(bc.count(), 2);
        }

        println!(
            "weak = {}, strong = {}",
            Arc::weak_count(&bc),
            Arc::strong_count(&bc)
        );
    }

    #[test]
    fn test_table_iterator_fwd_bwd() {
        let (src, size) = build_table(build_data());
        let data = build_data();
        let bc = Arc::new(Cache::new(128));

        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();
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
            if let Some((k, v)) = current_key_val(&iter) {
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
            Arc::new(DefaultCmp),
            &opt.compressor_list,
            true,
            &src,
            &footer.meta_index,
            size,
        )
        .unwrap();
        assert!(metaindex.iter().next().is_none());

        let table = Table::new_raw(
            options::for_test(),
            Arc::new(Cache::new(128)),
            wrap_buffer(src),
            size,
        )
        .unwrap();
        assert!(table.filters.is_none());
        for (k, v) in build_data() {
            let got = next_entry(&table, k.as_bytes()).unwrap();
            assert_eq!(got, Some((k.as_bytes().to_vec(), v.as_bytes().to_vec())));
        }

        let (src, size) = build_table(build_data());
        let table = Table::new_raw(opt, Arc::new(Cache::new(128)), wrap_buffer(src), size).unwrap();
        assert!(table.filters.is_none());
        assert!(next_entry(&table, b"abc").unwrap().is_some());
    }

    /// Iterators share their table instead of copying it (and its options).
    #[test]
    fn test_table_iterators_share_the_table() {
        let (src, size) = build_table(build_data());
        let opt = options::for_test();
        let table = Table::new_raw(
            opt.clone(),
            Arc::new(Cache::new(128)),
            wrap_buffer(src),
            size,
        )
        .unwrap();
        let envs = Arc::strong_count(&opt.env);
        let iters = [table.iter(), table.verifying_iter(), table.salvage_iter()];
        assert_eq!(Arc::strong_count(&table), 1 + iters.len());
        assert_eq!(Arc::strong_count(&opt.env), envs);
    }

    #[test]
    fn test_table_iterator_filter() {
        let (src, size) = build_table(build_data());
        let bc = Arc::new(Cache::new(128));

        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();
        assert!(table.filters.is_some());
        let filter_reader = table.filters.clone().unwrap();
        let mut iter = table.iter();
        while let Some((k, _)) = iter.next() {
            assert!(filter_reader.key_may_match(iter.current_block_off as u64, &k));
            assert!(!filter_reader.key_may_match(iter.current_block_off as u64, b"somerandomkey"));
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

        let (src, size) = build_table(build_data());
        let mut opt = options::for_test();
        opt.filter_policy = Some(Arc::new(RejectAll));
        let table = Table::new_raw(opt, Arc::new(Cache::new(128)), wrap_buffer(src), size).unwrap();

        assert!(table.filters.is_none());
        assert_eq!(
            next_entry(&table, b"abc").unwrap(),
            Some((b"abc".to_vec(), b"def".to_vec()))
        );
    }

    #[test]
    fn test_table_iterator_state_behavior() {
        let (src, size) = build_table(build_data());
        let bc = Arc::new(Cache::new(128));

        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();

        // behavior test

        // See comment on valid()
        assert!(!iter.valid());
        assert!(current_key_val(&iter).is_none());
        assert!(!iter.prev());

        assert!(iter.advance());
        let first = current_key_val(&iter);
        assert!(iter.valid());
        assert!(current_key_val(&iter).is_some());

        assert!(iter.advance());
        assert!(iter.prev());
        assert!(iter.valid());

        iter.reset();
        assert!(!iter.valid());
        assert!(current_key_val(&iter).is_none());
        assert_eq!(first, iter.next());
    }

    #[test]
    fn test_table_iterator_behavior_standard() {
        let mut data = build_data();
        data.truncate(4);
        let (src, size) = build_table(data);
        let bc = Arc::new(Cache::new(128));
        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();
        test_iterator_properties(table.iter());
    }

    #[test]
    fn test_table_iterator_values() {
        let (src, size) = build_table(build_data());
        let data = build_data();
        let bc = Arc::new(Cache::new(128));

        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();
        let mut i = 0;

        iter.next();
        iter.next();

        // Go back to previous entry, check, go forward two entries, repeat
        // Verifies that prev/next works well.
        loop {
            iter.prev();

            if let Some((k, v)) = current_key_val(&iter) {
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
        let (src, size) = build_table(build_data());
        let bc = Arc::new(Cache::new(128));

        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();

        iter.seek(b"bcd");
        assert!(iter.valid());
        assert_eq!(
            current_key_val(&iter),
            Some((b"bcd".to_vec(), b"asa".to_vec()))
        );
        iter.seek(b"abc");
        assert!(iter.valid());
        assert_eq!(
            current_key_val(&iter),
            Some((b"abc".to_vec(), b"def".to_vec()))
        );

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
        let (src, size) = build_table(build_data());
        let bc = Arc::new(Cache::new(128));
        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();

        // Block 1 ends with "bcd", block 2 with "xzz".
        iter.seek(b"bcde");
        assert_eq!(
            current_key_val(&iter).map(|(k, _)| k),
            Some(b"bsr".to_vec())
        );
        iter.seek(b"xzzz");
        assert_eq!(
            current_key_val(&iter).map(|(k, _)| k),
            Some(b"zzz".to_vec())
        );
    }

    fn assert_stopped(iter: &TableIterator) {
        assert!(!iter.valid());
        assert_corruption(iter);
    }

    fn assert_corruption(iter: &TableIterator) {
        let e = iter
            .status()
            .expect_err("an unreadable block must be reported");
        assert_eq!(e.code, error::StatusCode::Corruption, "{e}");
    }

    // An unreadable data block stops iteration with an error instead of being skipped: a caller
    // must be able to tell a table it read completely from one it did not.
    #[test]
    fn test_table_iterator_stops_at_unreadable_block() {
        // build_data() makes three data blocks; the second one holds "bsr".."xzz".
        let (src, size) = build_table_with_corrupt_block(1);
        let bc = Arc::new(Cache::new(128));
        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();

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
        assert_eq!(current_key_val(&iter).unwrap().0, b"abd");
        assert!(iter.status().is_ok());
    }

    #[test]
    fn test_table_iterator_backward_stops_at_unreadable_block() {
        let (src, size) = build_table_with_corrupt_block(1);
        let bc = Arc::new(Cache::new(128));
        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();

        let mut iter = table.iter();
        iter.seek_to_last();
        assert_eq!(current_key_val(&iter).unwrap().0, b"zzz");
        assert!(!iter.prev());
        assert_stopped(&iter);

        // The last data block holds only "zzz".
        let (src, size) = build_table_with_corrupt_block(2);
        let bc = Arc::new(Cache::new(128));
        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();

        let mut iter = table.iter();
        iter.seek_to_last();
        assert_stopped(&iter);
    }

    #[test]
    fn test_table_verifying_iter_checks_checksums() {
        let (src, size) = build_table_with_corrupt_block(1);
        let mut opt = options::for_test();
        opt.verify_checksums = false;
        let table = Table::new_raw(opt, Arc::new(Cache::new(128)), wrap_buffer(src), size).unwrap();

        let mut iter = table.verifying_iter();
        while iter.advance() {}
        let e = iter.status().unwrap_err();
        assert!(e.err.contains("checksum"), "{e}");
    }

    // A salvaging iterator steps over an unreadable block in either direction but reports it.
    #[test]
    fn test_table_salvage_iter_skips_unreadable_block() {
        let (src, size) = build_table_with_corrupt_block(1);
        let bc = Arc::new(Cache::new(128));
        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();

        let mut iter = table.salvage_iter();
        let keys: Vec<_> = LdbIteratorIter::wrap(&mut iter).map(|(k, _)| k).collect();
        assert_eq!(keys, vec![&b"abc"[..], b"abd", b"bcd", b"zzz"]);
        assert_corruption(&iter);

        let mut iter = table.salvage_iter();
        iter.seek_to_last();
        let mut keys = vec![current_key_val(&iter).unwrap().0];
        while iter.prev() {
            keys.push(current_key_val(&iter).unwrap().0);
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
        let table = Table::new_raw(
            opt.clone(),
            Arc::new(Cache::new(128)),
            wrap_buffer(src.clone()),
            size,
        )
        .unwrap();
        let (handle, _) = BlockHandle::decode(&table.indexblock.iter().next().unwrap().1).unwrap();
        // The first entry's key length now runs past the block's data region.
        src[handle.offset() as usize + 1] = 0x7f;

        let table = Table::new_raw(opt, Arc::new(Cache::new(128)), wrap_buffer(src), size).unwrap();
        let mut iter = table.iter();
        assert!(!iter.advance());
        let e = iter.status().unwrap_err();
        assert!(e.err.contains("bad entry in block"), "{e}");
        assert!(next_entry(&table, b"abc").is_err());
    }

    /// Without a filter policy the metaindex block is not read, as in LevelDB, so a damaged one
    /// cannot fail the open; with a policy it only costs the table its filter.
    #[test]
    fn test_table_with_unreadable_metaindex() {
        let (mut src, size) = build_table(build_data());
        let meta = read_footer(&src, size).unwrap().meta_index;
        src[meta.offset() as usize] ^= 0x01;

        for filter_policy in [None, options::for_test().filter_policy] {
            let opt = Options {
                filter_policy,
                ..options::for_test()
            };
            assert!(opt.verify_checksums);
            let table = Table::new_raw(
                opt,
                Arc::new(Cache::new(128)),
                wrap_buffer(src.clone()),
                size,
            )
            .unwrap();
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
        let count_off = (meta.offset() + meta.size()) as usize - 4;
        src[count_off..count_off + 4].copy_from_slice(&u32::MAX.to_le_bytes());

        let table = Table::new_raw(opt, Arc::new(Cache::new(128)), wrap_buffer(src), size).unwrap();
        assert!(table.filters.is_none());
        for (k, v) in build_data() {
            let got = next_entry(&table, k.as_bytes()).unwrap();
            assert_eq!(got, Some((k.as_bytes().to_vec(), v.as_bytes().to_vec())));
        }
    }

    /// A data block whose restart array is corrupt fails to read, and never enters the cache.
    #[test]
    fn test_table_rejects_block_with_bad_restarts() {
        let mut opt = options::for_test();
        opt.block_size = 32;
        opt.verify_checksums = false;
        let (mut src, size) = build_table(build_data());
        let bc = Arc::new(Cache::new(1 << 20));
        let table =
            Table::new_raw(opt.clone(), bc.clone(), wrap_buffer(src.clone()), size).unwrap();
        let (handle, _) = BlockHandle::decode(&table.indexblock.iter().next().unwrap().1).unwrap();
        // The block is stored uncompressed (see `first_data_block_type`); claim more restart
        // points than it can hold.
        let count_off = (handle.offset() + handle.size()) as usize - 4;
        src[count_off..count_off + 4].copy_from_slice(&u32::MAX.to_le_bytes());

        let table = Table::new_raw(opt, bc.clone(), wrap_buffer(src), size).unwrap();
        let cached = bc.count();
        let mut iter = table.iter();
        assert!(!iter.advance());
        let e = iter.status().unwrap_err();
        assert_eq!(e.code, error::StatusCode::Corruption);
        assert!(e.err.contains("bad block contents"), "{e}");
        assert!(next_entry(&table, b"abc").is_err());
        assert_eq!(bc.count(), cached);
    }

    #[test]
    fn test_table_get() {
        let (src, size) = build_table(build_data());
        let bc = Arc::new(Cache::new(128));

        let table =
            Table::new_raw(options::for_test(), bc.clone(), wrap_buffer(src), size).unwrap();
        let table2 = table.clone();

        let mut _iter = table.iter();
        // Test that all of the table's entries are reachable via get()
        for (k, v) in LdbIteratorIter::wrap(&mut _iter) {
            let r = next_entry(&table2, &k);
            assert_eq!(Ok(Some((k, v))), r);
        }

        assert_eq!(bc.count(), 3);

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

        let bc = Arc::new(Cache::new(128));
        let table = Table::new(options::for_test(), bc, wrap_buffer(src), size).unwrap();
        let filter_reader = table.filters.clone().unwrap();

        // Check that we're actually using internal keys
        let mut _iter = table.iter();
        for (ref k, ref v) in LdbIteratorIter::wrap(&mut _iter) {
            assert_eq!(k.len(), 3 + 8);
            let (result_k, result_v) = next_entry(&table, k).unwrap().unwrap();
            assert_eq!(
                (k.to_vec(), v.to_vec()),
                (result_k.to_vec(), result_v.to_vec())
            );
        }

        assert!(next_entry(
            &table,
            LookupKey::new(b"abc", SequenceNumber::of(1000))
                .internal_key()
                .as_bytes()
        )
        .unwrap()
        .is_some());

        let mut iter = table.iter();

        while let Some((k, _)) = iter.next() {
            let lk = LookupKey::new(&k, SequenceNumber::of(123));
            let userkey = lk.user_key();

            assert!(filter_reader.key_may_match(iter.current_block_off as u64, userkey.as_bytes()));
            assert!(!filter_reader.key_may_match(iter.current_block_off as u64, b"somerandomkey"));
        }
    }

    #[test]
    fn test_table_reader_checksum() {
        let bc = Arc::new(Cache::new(128));
        let (mut src, size) = build_table(build_data());

        src[10] += 1;

        let table = Table::new_raw(options::for_test(), bc, wrap_buffer(src), size).unwrap();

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
        use crate::util::error::StatusCode;

        let (mut src, size) = build_table(build_data());

        // Decode the footer so we have a real BlockHandle to a stored block (the index block).
        let footer = read_footer(&src as &dyn RandomAccess, size).unwrap();
        let index_handle = footer.index;

        // Corrupt the stored CRC trailer of the index block. The trailer sits right after the
        // block data and its 1-byte compression flag. Corrupting only the checksum (not the data)
        // isolates the verify_checksums gate: the block still decompresses fine, but the CRC will
        // no longer match.
        let cksum_off = (index_handle.offset() + index_handle.size()) as usize
            + crate::table::table_builder::TABLE_BLOCK_COMPRESS_LEN;
        src[cksum_off] = src[cksum_off].wrapping_add(1);

        // With verify_checksums = true (the default), the corruption is detected.
        let mut opt_verify = options::for_test();
        assert!(opt_verify.verify_checksums);
        opt_verify.compressor = Some(compressor::SnappyCompressor::ID);
        let res = table_block::read_table_block(
            opt_verify.cmp,
            &opt_verify.compressor_list,
            true,
            &src as &dyn RandomAccess,
            &index_handle,
            size,
        );
        match res {
            Err(s) => assert_eq!(s.code, StatusCode::Corruption),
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
            &src as &dyn RandomAccess,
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
        let (mut src, size) = build_table(build_data());
        // The filter block is written right before the metaindex block; its last byte (base_lg)
        // precedes the 5-byte block trailer.
        let footer = read_footer(&src as &dyn RandomAccess, size).unwrap();
        let base_lg_off = footer.meta_index.offset() as usize
            - table_builder::TABLE_BLOCK_COMPRESS_LEN
            - table_builder::TABLE_BLOCK_CKSUM_LEN
            - 1;
        src[base_lg_off] = 0xff;

        let bc = Arc::new(Cache::new(128));
        let opt = options::for_test();
        assert!(opt.verify_checksums);
        let table = Table::new_raw(opt, bc.clone(), wrap_buffer(src.clone()), size).unwrap();
        assert!(table.filters.is_none());
        assert!(next_entry(&table, b"abc").unwrap().is_some());

        let mut opt = options::for_test();
        opt.verify_checksums = false;
        let table = Table::new_raw(opt, bc, wrap_buffer(src), size).unwrap();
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
                b.add(format!("key{:04}", i).as_bytes(), &[b'v'; 50])
                    .unwrap();
            }
            b.finish().unwrap();
        }
        let size = d.len();
        let table = Table::new_raw(opt, Arc::new(Cache::new(128)), wrap_buffer(d), size).unwrap();

        let index = table.indexblock.contents();
        let num_restarts = u32::decode_fixed(&index[index.len() - 4..]) as usize;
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
    /// recorded in the BlockHandle stored as the first entry of the index block, and the trailer
    /// type byte immediately follows that data.
    #[allow(clippy::ptr_arg)]
    fn first_data_block_type(src: &Vec<u8>) -> u8 {
        let footer = read_footer(src as &dyn RandomAccess, src.len()).unwrap();
        // The index block here is stored uncompressed by these tests, so read it raw via the
        // (NoneCompression-aware) block reader.
        let opt = options::for_test();
        let ix_block = table_block::read_table_block(
            opt.cmp,
            &opt.compressor_list,
            true,
            src as &dyn RandomAccess,
            &footer.index,
            src.len(),
        )
        .unwrap();
        let mut it = ix_block.iter();
        it.advance();
        let (_, val) = current_key_val(&it).unwrap();
        let (data_handle, _) = BlockHandle::decode(&val).unwrap();
        src[(data_handle.offset() + data_handle.size()) as usize]
    }

    /// A table whose single data block is incompressible must fall back to storing the block
    /// uncompressed (NoCompression, id 0) rather than bloating it with a 12.5%-threshold check on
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
        let bc = Arc::new(Cache::new(128));
        let table = Table::new_raw(opt, bc, wrap_buffer(d), size).unwrap();
        for (k, v) in &entries {
            let got = next_entry(&table, k).unwrap();
            assert_eq!(got.map(|(_, val)| val.to_vec()), Some(v.clone()));
        }
    }

    /// Regression: a highly compressible data block compresses past the 12.5% threshold and must
    /// stay stored with the (snappy) compressor's type id, not be downgraded to NoCompression.
    #[test]
    fn test_compressible_block_stays_compressed() {
        let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        let val = vec![b'a'; 200]; // very compressible
        for i in 0..256u32 {
            entries.push((format!("key{:08}", i).into_bytes(), val.clone()));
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
        let bc = Arc::new(Cache::new(128));
        let table = Table::new_raw(opt, bc, wrap_buffer(d), size).unwrap();
        for (k, v) in &entries {
            let got = next_entry(&table, k).unwrap();
            assert_eq!(got.map(|(_, val)| val.to_vec()), Some(v.clone()));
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
        use crate::rand::{RngCore, SeedableRng};
        use crate::util::test_util::test_iterator_matches_model;
        use std::collections::BTreeMap;

        let mut rnd = StdRng::seed_from_u64(0x7ab1e_2b1e);

        for &block_size in &[32usize, 256] {
            for &num_entries in &[0usize, 1, 3, 10, 50, 200] {
                let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
                for _ in 0..num_entries {
                    let klen = 1 + (rnd.next_u32() % 8) as usize;
                    let vlen = (rnd.next_u32() % 20) as usize;
                    let key: Vec<u8> = (0..klen)
                        .map(|_| b'a' + (rnd.next_u32() % 4) as u8)
                        .collect();
                    let val: Vec<u8> = (0..vlen).map(|_| (rnd.next_u32() % 256) as u8).collect();
                    model.insert(key, val);
                }

                let mut opt = options::for_test();
                opt.block_size = block_size;
                opt.compressor = None;

                let mut d = Vec::new();
                {
                    let mut b = TableBuilder::new_raw(opt.clone(), &mut d);
                    for (k, v) in model.iter() {
                        b.add(k, v).unwrap();
                    }
                    b.finish().unwrap();
                }
                let size = d.len();
                let bc = Arc::new(Cache::new(128));
                let table = Table::new_raw(opt, bc, wrap_buffer(d), size).unwrap();

                test_iterator_matches_model(&model, || table.iter(), &mut rnd);
            }
        }
    }
}
