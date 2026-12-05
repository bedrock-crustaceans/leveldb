use crate::engine::sansio::{BlockStart, Need, Poll, PollIterator, Supplied, mismatch};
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
use crate::util::compressor::Scratch;
use crate::util::error::{self, Error, Result, err};
use crate::util::iterator::LdbIterator;
use crate::util::types::FileNum;
use bytes::Bytes;

use std::cmp::Ordering;
use std::sync::Arc;

#[cfg(test)]
fn read_footer(src: &[u8], size: usize) -> Result<Footer> {
    let request = plan_footer_read(size)?;
    parse_footer(&table_block::fetch(&Bytes::copy_from_slice(src), request))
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
    source: Option<Bytes>,

    footer: Footer,
    indexblock: Block,
    filters: Option<FilterBlockReader>,
}

impl Table {
    fn new_raw(
        file_num: FileNum,
        opt: impl Into<Arc<Options>>,
        file: Bytes,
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

    /// Builds a reader from the parts of an opened table. Without a `source`, blocks must be
    /// supplied by the owner, as the engine does.
    pub fn from_open(
        file_num: FileNum,
        opt: Arc<Options>,
        size: usize,
        meta: TableMeta,
        source: Option<Bytes>,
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

    /// Opens the table in `file` of `size` bytes, reading internal keys.
    pub fn new(file_num: FileNum, opt: Options, file: Bytes, size: usize) -> Result<Arc<Table>> {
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

    /// The read that fetches the data block at `location`.
    pub fn plan_block(&self, location: &BlockHandle) -> Result<ReadRequest> {
        table_block::plan_block_read(location, self.file_size)
    }

    /// Decodes the bytes read for `request` into a block.
    pub fn decode_block(
        &self,
        request: ReadRequest,
        bytes: Bytes,
        verify_checksums: bool,
        scratch: &mut Scratch,
    ) -> Result<Block> {
        Table::decode_block_with(&self.opt, request, bytes, verify_checksums, scratch)
    }

    /// Whether decoding `bytes` is heavy enough to run as a job instead of inline.
    pub fn is_costly_decode(
        opt: &Options,
        request: ReadRequest,
        bytes: &[u8],
        verify_checksums: bool,
    ) -> bool {
        table_block::is_costly_decode(
            &opt.compressor_list,
            request,
            bytes,
            verify_checksums,
            opt.inline_decode_limit,
        )
    }

    /// Decodes the block for `request` out of a larger `window` of file bytes, at `start`.
    pub fn decode_block_from(
        &self,
        request: ReadRequest,
        window: &Bytes,
        start: usize,
        verify_checksums: bool,
        scratch: &mut Scratch,
    ) -> Result<Block> {
        table_block::decode_table_block_from(
            self.opt.cmp.clone(),
            &self.opt.compressor_list,
            verify_checksums,
            request,
            window,
            start,
            scratch,
        )
    }

    /// Decodes a block without a table, under the comparator and compressors of `opt`.
    pub fn decode_block_with(
        opt: &Options,
        request: ReadRequest,
        bytes: Bytes,
        verify_checksums: bool,
        scratch: &mut Scratch,
    ) -> Result<Block> {
        table_block::decode_table_block(
            opt.cmp.clone(),
            &opt.compressor_list,
            verify_checksums,
            request,
            bytes,
            scratch,
        )
    }

    /// Reads and decodes the block for `request` from the table's own source.
    pub fn load_block(&self, request: ReadRequest, verify_checksums: bool) -> Result<Block> {
        let Some(source) = &self.source else {
            return err(
                error::ErrorKind::NotSupported,
                "this table's blocks are supplied by its owner",
            );
        };
        let bytes = table_block::fetch(source, request);
        self.decode_block(request, bytes, verify_checksums, &mut Scratch::default())
    }

    #[cfg(test)]
    fn read_block(&self, location: &BlockHandle, verify_checksums: bool) -> Result<Block> {
        let request = self.plan_block(location)?;
        self.load_block(request, verify_checksums)
    }

    #[cfg(test)]
    pub fn stored_data_blocks(&self, file: &[u8]) -> Vec<Vec<u8>> {
        let mut iter = self.indexblock.iter();
        let mut blocks = Vec::new();
        while iter.advance() {
            let (handle, _) = iter.value().and_then(BlockHandle::decode).unwrap();
            let start = usize::try_from(handle.offset()).unwrap();
            let end = start + usize::try_from(handle.size()).unwrap() + 5;
            blocks.push(file[start..end].to_vec());
        }
        blocks
    }

    /// Returns the offset of the block that contains `key`.
    pub fn approx_offset_of(&self, key: &[u8]) -> usize {
        let mut iter = self.indexblock.iter();

        iter.seek(key);

        let offset = match iter.value().and_then(BlockHandle::decode) {
            Some((location, _)) => location.offset(),
            None => self.footer.meta_index.offset(),
        };
        usize::try_from(offset).unwrap_or(usize::MAX)
    }

    /// Returns an iterator over the table that reads its data blocks as `read_opts` says.
    pub fn iter_with(self: &Arc<Self>, read_opts: TableReadOptions) -> TableIterator {
        TableIterator {
            current_block: None,
            current_handle: None,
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

    /// Finds the data block that may hold `key`, or `None` if the index places `key` after every
    /// block or the filter rules it out.
    pub fn locate_block(&self, key: &[u8]) -> Result<Option<BlockHandle>> {
        let located = self.indexblock.seek_with(key, |last_in_block, h| {
            if self.opt.cmp.cmp(key, last_in_block) == Ordering::Greater {
                return Ok(None);
            }
            match BlockHandle::decode(h) {
                Some((handle, _)) => Ok(Some(handle)),
                None => err(
                    error::ErrorKind::Corruption,
                    &format!("Couldn't decode corrupt blockhandle {h:?}"),
                ),
            }
        })?;
        let Some(handle) = located.transpose()?.flatten() else {
            return Ok(None);
        };

        if let Some(filters) = &self.filters
            && !filters.key_may_match(handle.offset(), key)
        {
            return Ok(None);
        }
        Ok(Some(handle))
    }

    /// Returns what `saver` makes of the first entry at or after `key` in `block`, or `None` if
    /// there is no such entry or `saver` declines it. The entry need not match `key`: with internal
    /// keys it is the newest version of the user key at or below the sequence number, if there
    /// is one, but may be another user key, so `saver` decides.
    pub fn get_in_block<R>(
        &self,
        block: &Block,
        key: &[u8],
        saver: impl FnOnce(&[u8], &[u8]) -> Option<R>,
    ) -> Result<Option<R>> {
        let found = block.seek_with(key, |k, v| {
            (self.opt.cmp.cmp(k, key) >= Ordering::Equal)
                .then(|| saver(k, v))
                .flatten()
        })?;
        Ok(found.flatten())
    }

    /// Looks `key` up, as LevelDB's `Table::InternalGet`: returns what `saver` makes of the first
    /// entry at or after `key` in the block that would hold it, or `None` if there is none or the
    /// filter rules `key` out.
    #[cfg(test)]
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
    table: Arc<Table>,
    read_opts: TableReadOptions,
    current_block: Option<BlockIter>,
    current_handle: Option<BlockHandle>,
    index_block: BlockIter,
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
                    self.current_handle = Some(handle);
                }
            }
            Err(e) => self.save_error(e),
        }
    }

    fn save_error(&mut self, e: Error) {
        self.err.get_or_insert(e);
    }

    fn stopped(&self) -> bool {
        self.err.is_some() && !self.read_opts.skip_unreadable_blocks
    }

    fn release_block(&mut self) {
        if let Some(Err(e)) = self.current_block.take().as_ref().map(LdbIterator::status) {
            self.save_error(e);
        }
    }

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

        if !self.index_block.valid() {
            return Ok(());
        }

        self.load(Then::Seek(to.to_vec()), Direction::Forward)?;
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
        self.current_block.as_ref().is_some_and(LdbIterator::valid)
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.current_block.as_ref()?.current_entry()
    }

    fn block_start(&self) -> Option<BlockStart> {
        let block = self
            .current_block
            .as_ref()
            .filter(|block| block.at_first_entry())?;
        let request = self.table.plan_block(self.current_handle.as_ref()?).ok()?;
        let (last_key, entries) = block.last_key_and_entries()?;
        Some(BlockStart {
            file: self.table.file_num,
            request,
            contents: block.contents(),
            last_key,
            entries,
        })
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
mod tests;
