use crate::options::Options;
use crate::table::block::{Block, BlockIter};
use crate::table::blockhandle::BlockHandle;
use crate::table::filter;
use crate::table::filter_block::FilterBlockReader;
use crate::table::format::Footer;
use crate::table::table_block;
use crate::table::table_open::{Opening, TableMeta, TableOpen};
#[cfg(test)]
use crate::table::table_open::{parse_footer, plan_footer_read};
use crate::util::cmp::KeyOrder;
use crate::util::compressor::Scratch;
use crate::util::entry_cursor::{BlockingCursor, EntryCursor};
use crate::util::error::mismatch;
use crate::util::error::{self, Error, Result, err};
use crate::util::poll_cursor::{BlockStart, Need, PollCursor, Polled, ReadRequest, Supplied};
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
    /// Steps over data blocks that cannot be read instead of stopping at the first one.
    /// `status()` still reports the first error. Meant for salvaging a damaged table.
    pub skip_unreadable_blocks: bool,
}

/// A table reader, shared by the table cache and every iterator over it.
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

    /// Builds a reader from the parts of an opened table. Without a `source`, the owner must
    /// supply blocks.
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

    /// Returns `opt` adapted to read tables of internal keys, with the internal key comparator
    /// and filter policy.
    pub fn internal_options(mut opt: Options) -> Options {
        opt.cmp = KeyOrder::internal(opt.cmp.clone());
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
        while iter.step_forward() {
            let (handle, _) = iter.value().and_then(BlockHandle::decode).unwrap();
            let start = usize::try_from(handle.offset()).unwrap();
            let end = start + usize::try_from(handle.size()).unwrap() + 5;
            blocks.push(file[start..end].to_vec());
        }
        blocks
    }

    /// The offset of the block that contains `key`.
    pub fn approx_offset_of(&self, key: &[u8]) -> usize {
        let mut iter = self.indexblock.iter();

        iter.seek_ge(key);

        let offset = match iter.value().and_then(BlockHandle::decode) {
            Some((location, _)) => location.offset(),
            None => self.footer.meta_index.offset(),
        };
        usize::try_from(offset).unwrap_or(usize::MAX)
    }

    /// Returns an iterator over the table that reads data blocks as `read_opts` says.
    pub fn iter_with(self: &Arc<Self>, read_opts: TableReadOptions) -> TableIterator {
        TableIterator {
            table: self.clone(),
            read_opts,
            index_block: self.indexblock.iter(),
            current_block: None,
            current_handle: None,
            seek_key: Vec::new(),
            err: None,
            awaiting: None,
        }
    }

    fn iter_checking(
        self: &Arc<Self>,
        verify_checksums: bool,
        skip_unreadable_blocks: bool,
    ) -> TableIterator {
        self.iter_with(TableReadOptions {
            verify_checksums,
            skip_unreadable_blocks,
        })
    }

    /// An iterator that verifies checksums as `Options::verify_checksums` says.
    pub fn iter(self: &Arc<Self>) -> TableIterator {
        self.iter_checking(self.opt.verify_checksums, false)
    }

    /// Like `iter`, but always verifies checksums.
    pub fn verifying_iter(self: &Arc<Self>) -> TableIterator {
        self.iter_checking(true, false)
    }

    /// Like `iter`, but steps over data blocks that cannot be read (see
    /// [`TableReadOptions::skip_unreadable_blocks`]).
    pub fn salvage_iter(self: &Arc<Self>) -> TableIterator {
        self.iter_checking(self.opt.verify_checksums, true)
    }

    /// Finds the data block that may hold `key`, or `None` if the index places `key` after every
    /// block or the filter rules it out.
    pub fn locate_block(&self, key: &[u8]) -> Result<Option<BlockHandle>> {
        let in_index = self.indexblock.seek_with(key, |separator, encoded| {
            if self.opt.cmp.compare(key, separator) == Ordering::Greater {
                return Ok(None);
            }
            BlockHandle::decode(encoded)
                .map(|(handle, _)| Some(handle))
                .ok_or_else(|| {
                    Error::new(
                        error::ErrorKind::Corruption,
                        &format!("Couldn't decode corrupt blockhandle {encoded:?}"),
                    )
                })
        })?;
        let Some(handle) = in_index.transpose()?.flatten() else {
            return Ok(None);
        };
        let excluded = self
            .filters
            .as_ref()
            .is_some_and(|filters| !filters.may_contain(handle.offset(), key));
        Ok((!excluded).then_some(handle))
    }

    /// Returns what `saver` makes of the first entry at or after `key` in `block`, or `None` if
    /// there is none or `saver` declines it. The entry need not match `key`, so `saver` decides.
    pub fn get_in_block<R>(
        &self,
        block: &Block,
        key: &[u8],
        saver: impl FnOnce(&[u8], &[u8]) -> Option<R>,
    ) -> Result<Option<R>> {
        let cmp = &self.opt.cmp;
        let found = block.seek_with(key, |k, v| {
            if cmp.compare(k, key) == Ordering::Less {
                None
            } else {
                saver(k, v)
            }
        })?;
        Ok(found.flatten())
    }

    /// Returns what `saver` makes of the first entry at or after `key` in the block that would
    /// hold it, or `None` if there is none or the filter rules `key` out.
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

/// A two-level iterator over a table: the index block locates the data blocks.
pub struct TableIterator {
    table: Arc<Table>,
    read_opts: TableReadOptions,
    index_block: BlockIter,
    current_block: Option<BlockIter>,
    current_handle: Option<BlockHandle>,
    seek_key: Vec<u8>,
    err: Option<Error>,
    awaiting: Option<Awaiting>,
}

#[derive(Clone, Copy)]
enum Landing {
    Seek,
    First,
    Last,
}

#[derive(Clone, Copy)]
enum Heading {
    Forward,
    Backward,
}

impl Heading {
    fn landing(self) -> Landing {
        match self {
            Heading::Forward => Landing::First,
            Heading::Backward => Landing::Last,
        }
    }
}

struct Awaiting {
    handle: BlockHandle,
    landing: Landing,
    heading: Heading,
}

impl TableIterator {
    fn load(&mut self, landing: Landing, heading: Heading) -> Polled {
        let Some((handle, _)) = self.index_block.value().and_then(BlockHandle::decode) else {
            let corrupt = Error::new(
                error::ErrorKind::Corruption,
                "Couldn't decode corrupt block handle",
            );
            self.apply(None, Err(corrupt), landing);
            return Ok(());
        };
        match self.table.plan_block(&handle) {
            Ok(request) => {
                self.awaiting = Some(Awaiting {
                    handle,
                    landing,
                    heading,
                });
                Err(Need::Block {
                    file: self.table.file_num,
                    request,
                    verify: self.read_opts.verify_checksums,
                })
            }
            Err(e) => {
                self.apply(Some(handle), Err(e), landing);
                Ok(())
            }
        }
    }

    fn apply(&mut self, handle: Option<BlockHandle>, block: Result<Block>, landing: Landing) {
        let block = match block {
            Ok(block) => block,
            Err(e) => return self.note_error(e),
        };
        let mut iter = block.iter();
        match landing {
            Landing::Seek => iter.seek_ge(&self.seek_key),
            Landing::First => {
                iter.step_forward();
            }
            Landing::Last => iter.seek_last(),
        }
        self.current_block = Some(iter);
        self.current_handle = handle.or(self.current_handle);
    }

    fn note_error(&mut self, e: Error) {
        self.err.get_or_insert(e);
    }

    fn stopped(&self) -> bool {
        self.err.is_some() && !self.read_opts.skip_unreadable_blocks
    }

    fn release_block(&mut self) {
        let status = self.current_block.take().map(|block| block.failure());
        if let Some(Err(e)) = status {
            self.note_error(e);
        }
    }

    fn step_index(&mut self, heading: Heading) -> bool {
        match heading {
            Heading::Forward => self.index_block.step_forward(),
            Heading::Backward => self.index_block.step_back(),
        }
    }

    fn skip_empty(&mut self, heading: Heading) -> Polled {
        while !self.is_valid() {
            self.release_block();
            if self.stopped() || !self.step_index(heading) {
                return Ok(());
            }
            self.load(heading.landing(), heading)?;
        }
        Ok(())
    }
}

impl EntryCursor for TableIterator {
    fn is_valid(&self) -> bool {
        self.current_block
            .as_ref()
            .is_some_and(EntryCursor::is_valid)
    }

    fn entry(&self) -> Option<(&[u8], &[u8])> {
        self.current_block.as_ref()?.entry()
    }

    fn rewind(&mut self) {
        self.awaiting = None;
        self.index_block.rewind();
        self.release_block();
    }

    fn failure(&self) -> Result<()> {
        self.index_block.failure()?;
        if let Some(e) = &self.err {
            return Err(e.clone());
        }
        self.current_block
            .as_ref()
            .map_or(Ok(()), EntryCursor::failure)
    }
}

impl PollCursor for TableIterator {
    fn poll_step_forward(&mut self) -> Polled {
        self.awaiting = None;
        if self
            .current_block
            .as_mut()
            .is_some_and(BlockingCursor::step_forward)
        {
            return Ok(());
        }
        self.skip_empty(Heading::Forward)
    }

    fn poll_seek_ge(&mut self, to: &[u8]) -> Polled {
        self.awaiting = None;
        if self.stopped() {
            return Ok(());
        }
        self.release_block();
        self.index_block.seek_ge(to);
        if !self.index_block.is_valid() {
            return Ok(());
        }
        self.seek_key.clear();
        self.seek_key.extend_from_slice(to);
        self.load(Landing::Seek, Heading::Forward)?;
        self.skip_empty(Heading::Forward)
    }

    fn poll_step_back(&mut self) -> Polled {
        self.awaiting = None;
        let Some(block) = self.current_block.as_mut().filter(|block| block.is_valid()) else {
            return Ok(());
        };
        if block.step_back() {
            return Ok(());
        }
        self.skip_empty(Heading::Backward)
    }

    fn poll_seek_last(&mut self) -> Polled {
        self.awaiting = None;
        if self.stopped() {
            return Ok(());
        }
        self.release_block();
        self.index_block.seek_last();
        if !self.index_block.is_valid() {
            return Ok(());
        }
        self.load(Landing::Last, Heading::Backward)?;
        self.skip_empty(Heading::Backward)
    }

    fn supply(&mut self, supplied: Result<Supplied>) -> Polled {
        let Some(Awaiting {
            handle,
            landing,
            heading,
        }) = self.awaiting.take()
        else {
            return Ok(());
        };
        let block = supplied.and_then(|supplied| match supplied {
            Supplied::Block(block) => Ok(block),
            Supplied::Table(_) => Err(mismatch()),
        });
        self.apply(Some(handle), block, landing);
        self.skip_empty(heading)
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
}

#[cfg(test)]
mod tests;
