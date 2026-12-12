use crate::options::Options;
use crate::table::block::BlockContents;
use crate::table::block_builder::BlockBuilder;
use crate::table::blockhandle::BlockHandle;
use crate::table::filter::{InternalFilterPolicy, SharedFilterPolicy};
use crate::table::filter_block::FilterBlockBuilder;
use crate::table::format::{
    BLOCK_TRAILER_LEN, FULL_FOOTER_LENGTH, Footer, TABLE_BLOCK_COMPRESS_LEN,
};
use crate::util::cmp::Comparator;
use crate::util::compressor::{Compressor, NO_COMPRESSION, Scratch};
use crate::util::crc::{self, mask_crc};
use crate::util::error::{Error, ErrorKind, Result, err};

use std::cmp::Ordering;
use std::io::Write;
use std::sync::Arc;

use bytes::Bytes;

/// Builds a table: data blocks, meta blocks, a metaindex block, an index block and a footer.
///
/// The footer holds a block handle for the metaindex block, one for the index block, padding up
/// to 40 bytes, and the 8-byte magic number `0xdb4775248b80fb57`.
pub struct TableBuilder<Dst: Write> {
    opt: Options,
    sink: Sink<Dst>,

    num_entries: usize,
    prev_block_last_key: Vec<u8>,

    data_block: BlockBuilder,
    index_block: BlockBuilder,
    filter_block: Option<FilterBlockBuilder>,
    pending: Option<(Vec<u8>, BlockHandle)>,

    failed: Option<Error>,
}

struct Sink<Dst: Write> {
    dst: Dst,
    offset: usize,
    max_block_size: usize,
    scratch: Scratch,
}

impl<Dst: Write> Sink<Dst> {
    fn new(dst: Dst, opt: &Options) -> Sink<Dst> {
        Sink {
            dst,
            offset: 0,
            max_block_size: opt.compressor_list.max_block_size(),
            scratch: Scratch::default(),
        }
    }

    fn put(&mut self, block: &[u8], compressor: Option<&dyn Compressor>) -> Result<BlockHandle> {
        let packed = match compressor {
            Some(compressor) if block.len() <= self.max_block_size => {
                let encoded = compressor.encode_with(block, &mut self.scratch)?;
                let worthwhile = encoded.len() < block.len() - block.len() / 8;
                worthwhile.then(|| (compressor.id().get(), encoded))
            }
            _ => None,
        };
        let (kind, payload) = match &packed {
            Some((kind, encoded)) => (*kind, encoded.as_slice()),
            None => (NO_COMPRESSION, block),
        };

        let mut digest = crc::digest();
        digest.update(payload);
        digest.update(&[kind; TABLE_BLOCK_COMPRESS_LEN]);
        let [c0, c1, c2, c3] = mask_crc(digest.finalize()).to_le_bytes();

        self.dst.write_all(payload)?;
        self.dst.write_all(&[kind, c0, c1, c2, c3])?;

        let handle = BlockHandle::new(self.offset as u64, payload.len() as u64);
        self.offset += payload.len() + BLOCK_TRAILER_LEN;
        Ok(handle)
    }

    fn put_stored(&mut self, stored: &[u8]) -> Result<BlockHandle> {
        let Some(payload_len) = stored.len().checked_sub(BLOCK_TRAILER_LEN) else {
            return err(
                ErrorKind::Internal,
                "a stored block is shorter than its trailer",
            );
        };
        self.dst.write_all(stored)?;
        let handle = BlockHandle::new(self.offset as u64, payload_len as u64);
        self.offset += stored.len();
        Ok(handle)
    }
}

/// A data block as an existing table stores it: `stored` is its payload and trailer, and
/// `contents` is what the payload decodes to.
pub(crate) struct StoredBlock {
    pub(crate) contents: BlockContents,
    pub(crate) stored: Bytes,
}

fn require_increasing(
    cmp: &Comparator,
    last: Option<&[u8]>,
    key: &[u8],
    message: &str,
) -> Result<()> {
    match last {
        Some(last) if cmp.cmp(last, key) != Ordering::Less => {
            err(ErrorKind::InvalidArgument, message)
        }
        _ => Ok(()),
    }
}

fn add_handle_entry(block: &mut BlockBuilder, key: &[u8], handle: BlockHandle) {
    let mut scratch = [0_u8; BlockHandle::MAX_ENCODED_LEN];
    block.add(key, handle.encode_to(&mut scratch));
}

fn block_compressor(opt: &Options) -> Result<Option<&dyn Compressor>> {
    opt.compressor
        .map(|id| opt.compressor_list.get(id.get()))
        .transpose()
}

fn flush_block<Dst: Write>(
    block: &mut BlockBuilder,
    last_key: &mut Vec<u8>,
    sink: &mut Sink<Dst>,
    opt: &Options,
) -> Result<BlockHandle> {
    last_key.clear();
    last_key.extend_from_slice(block.last_key());
    let handle = sink.put(block.finish_in_place()?, block_compressor(opt)?)?;
    block.reset();
    Ok(handle)
}

fn check_separator(
    opt: &Options,
    last: &[u8],
    sep: &[u8],
    next: &[u8],
    context: &str,
) -> Result<()> {
    if opt.cmp.cmp(sep, next) != Ordering::Less {
        return err(
            ErrorKind::InvalidArgument,
            &format!("{context}: the index separator does not sort before the next block"),
        );
    }
    if opt.cmp.cmp(last, sep) == Ordering::Greater {
        return err(
            ErrorKind::InvalidArgument,
            &format!("{context}: the index separator sorts before the block's last key"),
        );
    }
    Ok(())
}

impl<Dst: Write> TableBuilder<Dst> {
    /// Creates a table builder for internal keys. The comparator and filter policy of `opt` are
    /// wrapped for internal keys.
    pub fn new(mut opt: Options, dst: Dst) -> TableBuilder<Dst> {
        opt.cmp = Comparator::internal(opt.cmp.clone());
        opt.filter_policy = opt
            .filter_policy
            .map(|policy| -> SharedFilterPolicy { Arc::new(InternalFilterPolicy::new(policy)) });
        TableBuilder::new_raw(opt, dst)
    }

    /// Like `new`, without wrapping the comparator for internal keys.
    pub fn new_raw(opt: Options, dst: Dst) -> TableBuilder<Dst> {
        let index_opt = Options {
            block_restart_interval: 1,
            ..opt.clone()
        };
        TableBuilder {
            sink: Sink::new(dst, &opt),
            data_block: BlockBuilder::new(&opt),
            index_block: BlockBuilder::new(&index_opt),
            filter_block: opt.filter_policy.clone().map(FilterBlockBuilder::new),
            opt,
            prev_block_last_key: Vec::new(),
            num_entries: 0,
            pending: None,
            failed: None,
        }
    }

    /// The number of entries added so far.
    pub fn entries(&self) -> usize {
        self.num_entries
    }

    /// The size the table would have if finished now.
    pub fn size_estimate(&self) -> usize {
        let filter = self
            .filter_block
            .as_ref()
            .map_or(0, FilterBlockBuilder::size_estimate);
        self.data_block.size_estimate()
            + self.index_block.size_estimate()
            + filter
            + self.sink.offset
            + FULL_FOOTER_LENGTH
    }

    fn ensure_healthy(&self) -> Result<()> {
        self.failed.as_ref().map_or(Ok(()), |e| Err(e.clone()))
    }

    fn record<T>(&mut self, outcome: Result<T>) -> Result<T> {
        if let Err(e) = &outcome {
            self.failed = Some(e.clone());
        }
        outcome
    }

    /// Adds an entry. The key must sort strictly after the last one added.
    pub fn add(&mut self, key: &[u8], val: &[u8]) -> Result<()> {
        self.ensure_healthy()?;
        let last = if self.data_block.entries() > 0 {
            Some(self.data_block.last_key())
        } else {
            Some(self.prev_block_last_key.as_slice()).filter(|prev| !prev.is_empty())
        };
        require_increasing(
            &self.opt.cmp,
            last,
            key,
            "TableBuilder::add: keys must be added in strictly increasing order",
        )?;

        let prepared = self.prepare_for(key);
        self.record(prepared)?;
        if let Some(filter_block) = &mut self.filter_block {
            filter_block.add_key(key);
        }
        self.num_entries += 1;
        self.data_block.add(key, val);
        Ok(())
    }

    fn prepare_for(&mut self, key: &[u8]) -> Result<()> {
        let full =
            self.data_block.entries() > 0 && self.data_block.size_estimate() >= self.opt.block_size;
        if full {
            self.write_data_block_before(key)?;
        }
        self.settle_pending(key)
    }

    fn settle_pending(&mut self, next_key: &[u8]) -> Result<()> {
        let Some((last, handle)) = self.pending.take() else {
            return Ok(());
        };
        let sep = self.opt.cmp.find_shortest_sep(&last, next_key);
        check_separator(&self.opt, &last, &sep, next_key, "TableBuilder")?;
        add_handle_entry(&mut self.index_block, &sep, handle);
        Ok(())
    }

    /// Ends the data block being built before `next_key`, as reaching the block size would.
    pub(crate) fn cut_before(&mut self, next_key: &[u8]) -> Result<()> {
        self.ensure_healthy()?;
        if self.data_block.entries() == 0 {
            return Ok(());
        }
        let cut = self.write_data_block_before(next_key);
        self.record(cut)
    }

    /// Ends the data block being built. If it holds exactly the entries of `block`, the block's
    /// stored bytes are written as they are instead of being compressed again.
    pub(crate) fn cut_reusing(&mut self, block: &StoredBlock) -> Result<()> {
        self.ensure_healthy()?;
        if self.data_block.entries() == 0 {
            return Ok(());
        }
        if self.pending.is_some() {
            return err(
                ErrorKind::Internal,
                "TableBuilder: a block index entry is pending",
            );
        }
        let cut = self.reuse_or_write(block);
        self.record(cut)
    }

    fn reuse_or_write(&mut self, block: &StoredBlock) -> Result<()> {
        self.prev_block_last_key.clear();
        self.prev_block_last_key
            .extend_from_slice(self.data_block.last_key());
        let contents = self.data_block.finish_in_place()?;
        let handle = if contents == &*block.contents {
            self.sink.put_stored(&block.stored)?
        } else {
            self.sink.put(contents, block_compressor(&self.opt)?)?
        };
        self.data_block.reset();
        self.pending = Some((self.prev_block_last_key.clone(), handle));
        self.start_filter_block()
    }

    fn start_filter_block(&mut self) -> Result<()> {
        match &mut self.filter_block {
            Some(filter_block) => filter_block.start_block(self.sink.offset),
            None => Ok(()),
        }
    }

    fn write_data_block_before(&mut self, next_key: &[u8]) -> Result<()> {
        let sep = self
            .opt
            .cmp
            .find_shortest_sep(self.data_block.last_key(), next_key);
        if self.opt.cmp.cmp(&sep, next_key) != Ordering::Less {
            return err(
                ErrorKind::InvalidArgument,
                "TableBuilder: the index separator does not sort before the next block",
            );
        }
        self.write_data_block(&sep)
    }

    fn write_data_block(&mut self, sep: &[u8]) -> Result<()> {
        if self.opt.cmp.cmp(self.data_block.last_key(), sep) == Ordering::Greater {
            return err(
                ErrorKind::InvalidArgument,
                "TableBuilder: the index separator sorts before the block's last key",
            );
        }
        let handle = flush_block(
            &mut self.data_block,
            &mut self.prev_block_last_key,
            &mut self.sink,
            &self.opt,
        )?;
        add_handle_entry(&mut self.index_block, sep, handle);
        self.start_filter_block()
    }

    /// Appends the data blocks of a run built by [`BlockRun`], whose keys sort after everything
    /// in the table so far. A table built from runs takes no entries through `add`.
    pub(crate) fn append_run(&mut self, run: Run) -> Result<()> {
        self.ensure_healthy()?;
        let appended = self.write_run(run);
        self.record(appended)
    }

    fn write_run(&mut self, run: Run) -> Result<()> {
        if self.data_block.entries() > 0 {
            return err(
                ErrorKind::Internal,
                "TableBuilder: a run cannot follow entries added one by one",
            );
        }
        if run.entries == 0 {
            return Ok(());
        }
        let last_pending = self.pending.as_ref().map(|(last, _)| last.as_slice());
        require_increasing(
            &self.opt.cmp,
            last_pending,
            &run.first_key,
            "TableBuilder: runs must be appended in strictly increasing key order",
        )?;
        self.settle_pending(&run.first_key)?;
        let base = self.sink.offset;
        self.sink.dst.write_all(&run.bytes)?;
        let mut next_key = 0;
        for block in &run.blocks {
            let start = base + usize::try_from(block.handle.offset()).unwrap_or(usize::MAX);
            let handle = BlockHandle::new(start as u64, block.handle.size());
            if let Some(filter_block) = &mut self.filter_block {
                filter_block.start_block(start)?;
                for index in next_key..block.keys_end {
                    let Some(key) = run.key(index) else {
                        return err(ErrorKind::Internal, "TableBuilder: a run lost its keys");
                    };
                    filter_block.add_key(key);
                }
                next_key = block.keys_end.max(next_key);
            }
            match &block.sep {
                Some(sep) => add_handle_entry(&mut self.index_block, sep, handle),
                None => self.pending = Some((run.last_key.clone(), handle)),
            }
        }
        self.sink.offset += run.bytes.len();
        self.num_entries += run.entries;
        self.prev_block_last_key = run.last_key;
        Ok(())
    }

    /// Writes the remaining blocks and the footer, flushes `dst` and returns the table size.
    #[cfg(test)]
    pub fn finish(self) -> Result<usize> {
        self.write_tail().map(|(size, _)| size)
    }

    /// Like `finish`, but also returns the destination.
    pub fn finish_with_dst(self) -> Result<(usize, Dst)> {
        self.write_tail()
    }

    fn write_tail(mut self) -> Result<(usize, Dst)> {
        self.ensure_healthy()?;

        if let Some((last, handle)) = self.pending.take() {
            let sep = self.opt.cmp.find_short_succ(&last);
            add_handle_entry(&mut self.index_block, &sep, handle);
            self.start_filter_block()?;
        }
        if self.data_block.entries() > 0 {
            let sep = self.opt.cmp.find_short_succ(self.data_block.last_key());
            self.write_data_block(&sep)?;
        }

        let TableBuilder {
            opt,
            mut sink,
            mut index_block,
            filter_block,
            ..
        } = self;
        let compressor = block_compressor(&opt)?;

        let mut meta_index = BlockBuilder::new(&opt);
        if let Some(filter_block) = filter_block {
            let name = format!("filter.{}", filter_block.filter_name());
            let handle = sink.put(&filter_block.finish()?, None)?;
            add_handle_entry(&mut meta_index, name.as_bytes(), handle);
        }
        let meta_index_handle = sink.put(meta_index.finish_in_place()?, compressor)?;
        let index_handle = sink.put(index_block.finish_in_place()?, compressor)?;

        let footer = Footer::new(meta_index_handle, index_handle).encode();
        sink.dst.write_all(&footer)?;
        sink.offset += footer.len();
        sink.dst.flush()?;
        Ok((sink.offset, sink.dst))
    }
}

/// The compressed data blocks of one stretch of a table, built separately and joined with
/// [`TableBuilder::append_run`].
pub(crate) struct Run {
    bytes: Vec<u8>,
    blocks: Vec<RunBlock>,
    keys: Vec<u8>,
    key_ends: Vec<usize>,
    first_key: Vec<u8>,
    last_key: Vec<u8>,
    entries: usize,
}

impl Run {
    pub(crate) fn entries(&self) -> usize {
        self.entries
    }

    pub(crate) fn first_key(&self) -> &[u8] {
        &self.first_key
    }

    pub(crate) fn last_key(&self) -> &[u8] {
        &self.last_key
    }

    pub(crate) fn size(&self) -> usize {
        self.bytes.len()
    }

    fn key(&self, index: usize) -> Option<&[u8]> {
        let end = *self.key_ends.get(index)?;
        let start = match index.checked_sub(1) {
            Some(before) => *self.key_ends.get(before)?,
            None => 0,
        };
        self.keys.get(start..end)
    }
}

struct RunBlock {
    handle: BlockHandle,
    sep: Option<Vec<u8>>,
    keys_end: usize,
}

/// Builds a [`Run`]: data blocks only, with the keys a filter needs and the index separators
/// between its blocks.
pub(crate) struct BlockRun {
    opt: Options,
    sink: Sink<Vec<u8>>,
    data_block: BlockBuilder,
    blocks: Vec<RunBlock>,
    keys: Option<(Vec<u8>, Vec<usize>)>,
    first_key: Vec<u8>,
    prev_block_last_key: Vec<u8>,
    entries: usize,
}

impl BlockRun {
    pub(crate) fn new(mut opt: Options, hint: usize) -> BlockRun {
        opt.cmp = Comparator::internal(opt.cmp.clone());
        BlockRun {
            keys: opt
                .filter_policy
                .is_some()
                .then(|| (Vec::new(), Vec::new())),
            data_block: BlockBuilder::new(&opt),
            sink: Sink::new(Vec::with_capacity(hint), &opt),
            opt,
            blocks: Vec::new(),
            first_key: Vec::new(),
            prev_block_last_key: Vec::new(),
            entries: 0,
        }
    }

    pub(crate) fn add(&mut self, key: &[u8], val: &[u8]) -> Result<()> {
        let last = if self.data_block.entries() > 0 {
            Some(self.data_block.last_key())
        } else {
            (self.entries > 0).then_some(self.prev_block_last_key.as_slice())
        };
        require_increasing(
            &self.opt.cmp,
            last,
            key,
            "BlockRun::add: keys must be added in strictly increasing order",
        )?;
        let full =
            self.data_block.entries() > 0 && self.data_block.size_estimate() >= self.opt.block_size;
        if full {
            let sep = self
                .opt
                .cmp
                .find_shortest_sep(self.data_block.last_key(), key);
            if self.opt.cmp.cmp(&sep, key) != Ordering::Less {
                return err(
                    ErrorKind::InvalidArgument,
                    "BlockRun: the index separator does not sort before the next block",
                );
            }
            self.write_block(Some(sep))?;
        }
        if self.entries == 0 {
            self.first_key.extend_from_slice(key);
        }
        if let Some((keys, ends)) = &mut self.keys {
            keys.extend_from_slice(key);
            ends.push(keys.len());
        }
        self.entries += 1;
        self.data_block.add(key, val);
        Ok(())
    }

    fn write_block(&mut self, sep: Option<Vec<u8>>) -> Result<()> {
        let handle = flush_block(
            &mut self.data_block,
            &mut self.prev_block_last_key,
            &mut self.sink,
            &self.opt,
        )?;
        self.blocks.push(RunBlock {
            handle,
            sep,
            keys_end: self.keys.as_ref().map_or(0, |(_, ends)| ends.len()),
        });
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Run> {
        if self.data_block.entries() > 0 {
            self.write_block(None)?;
        }
        let (keys, key_ends) = self.keys.unwrap_or_default();
        Ok(Run {
            bytes: self.sink.dst,
            blocks: self.blocks,
            keys,
            key_ends,
            first_key: self.first_key,
            last_key: self.prev_block_last_key,
            entries: self.entries,
        })
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn footer_decode_tolerates_any_bytes(bytes in proptest::collection::vec(any::<u8>(), 0..128)) {
            let _ = Footer::decode(&bytes);
        }

        #[test]
        fn footer_survives_a_roundtrip(handles in proptest::array::uniform4(any::<u64>())) {
            let [meta_offset, meta_size, index_offset, index_size] = handles;
            let footer = Footer::new(
                BlockHandle::new(meta_offset, meta_size),
                BlockHandle::new(index_offset, index_size),
            );
            let decoded = Footer::decode(&footer.encode()).unwrap();
            assert_eq!(
                [
                    decoded.meta_index.offset(),
                    decoded.meta_index.size(),
                    decoded.index.offset(),
                    decoded.index.size()
                ],
                handles
            );
        }
    }
}
