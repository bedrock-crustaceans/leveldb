use crate::options::Options;
use crate::table::block::BlockContents;
use crate::table::block_builder::BlockBuilder;
use crate::table::blockhandle::BlockHandle;
use crate::table::filter::{InternalFilterPolicy, SharedFilterPolicy};
use crate::table::filter_block::FilterBlockBuilder;
use crate::table::format::{
    BLOCK_TRAILER_LEN, FULL_FOOTER_LENGTH, Footer, TABLE_BLOCK_CKSUM_LEN, TABLE_BLOCK_COMPRESS_LEN,
};
use crate::util::cmp::Comparator;
use crate::util::compressor::{Compressor, NO_COMPRESSION, Scratch};
use crate::util::crc;
use crate::util::crc::mask_crc;
use crate::util::error::{Error, ErrorKind, Result, err};

use std::cmp::Ordering;
use std::io::Write;
use std::mem;
use std::sync::Arc;

use bytes::Bytes;
use integer_encoding::FixedIntWriter;

/// A table consists of DATA BLOCKs, META BLOCKs, a METAINDEX BLOCK, an INDEX BLOCK and a FOOTER.
///
/// DATA BLOCKs, META BLOCKs, INDEX BLOCK and METAINDEX BLOCK are built using the code in
/// the `block` module.
///
/// The FOOTER consists of a `BlockHandle` that points to the metaindex block, another pointing to
/// the index block, padding to fill up to 40 B and at the end the 8B magic number
/// 0xdb4775248b80fb57.
pub struct TableBuilder<Dst: Write> {
    opt: Options,
    file: BlockWriter<Dst>,

    num_entries: usize,
    prev_block_last_key: Vec<u8>,

    data_block: BlockBuilder,
    index_block: BlockBuilder,
    filter_block: Option<FilterBlockBuilder>,
    pending: Option<(Vec<u8>, BlockHandle)>,

    failed: Option<Error>,
}

struct BlockWriter<Dst: Write> {
    dst: Dst,
    offset: usize,
    max_block_size: usize,
    scratch: Scratch,
}

impl<Dst: Write> BlockWriter<Dst> {
    fn write_block(
        &mut self,
        block: &[u8],
        compressor: Option<&dyn Compressor>,
    ) -> Result<BlockHandle> {
        let compressed = match compressor {
            None => None,
            Some(_) if block.len() > self.max_block_size => None,
            Some(compressor) => Some((
                compressor.id().get(),
                compressor.encode_with(block, &mut self.scratch)?,
            ))
            .filter(|(_, compressed)| compressed.len() < block.len() - block.len() / 8),
        };
        let (ctype, data) = match &compressed {
            Some((ctype, compressed)) => (*ctype, compressed.as_slice()),
            None => (NO_COMPRESSION, block),
        };

        let mut digest = crc::digest();

        digest.update(data);
        digest.update(&[ctype; TABLE_BLOCK_COMPRESS_LEN]);

        self.dst.write_all(data)?;
        self.dst.write_all(&[ctype; TABLE_BLOCK_COMPRESS_LEN])?;
        self.dst.write_fixedint(mask_crc(digest.finalize()))?;

        let handle = BlockHandle::new(self.offset as u64, data.len() as u64);
        self.offset += data.len() + TABLE_BLOCK_COMPRESS_LEN + TABLE_BLOCK_CKSUM_LEN;

        Ok(handle)
    }

    fn write_stored(&mut self, stored: &[u8]) -> Result<BlockHandle> {
        let Some(size) = stored.len().checked_sub(BLOCK_TRAILER_LEN) else {
            return err(
                ErrorKind::Internal,
                "a stored block is shorter than its trailer",
            );
        };
        self.dst.write_all(stored)?;
        let handle = BlockHandle::new(self.offset as u64, size as u64);
        self.offset += stored.len();
        Ok(handle)
    }
}

/// A data block as an existing table stores it: `stored` is its payload and trailer, and
/// `contents` what the payload decodes to.
pub(crate) struct StoredBlock {
    pub(crate) contents: BlockContents,
    pub(crate) stored: Bytes,
}

impl<Dst: Write> TableBuilder<Dst> {
    /// Create a new table builder.
    /// The comparator in opt will be wrapped in a `InternalKeyCmp`, and the filter policy
    /// in an `InternalFilterPolicy`.
    pub fn new(mut opt: Options, dst: Dst) -> TableBuilder<Dst> {
        opt.cmp = Comparator::internal(opt.cmp.clone());
        opt.filter_policy = opt
            .filter_policy
            .map(|policy| -> SharedFilterPolicy { Arc::new(InternalFilterPolicy::new(policy)) });
        TableBuilder::new_raw(opt, dst)
    }

    /// Like `new()`, but doesn't wrap the comparator in an `InternalKeyCmp` (for testing)
    pub fn new_raw(opt: Options, dst: Dst) -> TableBuilder<Dst> {
        let index_opt = Options {
            block_restart_interval: 1,
            ..opt.clone()
        };
        let data_block = BlockBuilder::new(opt.clone());
        let filter_block = opt.filter_policy.clone().map(FilterBlockBuilder::new);
        let max_block_size = opt.compressor_list.max_block_size();
        TableBuilder {
            opt,
            file: BlockWriter {
                dst,
                offset: 0,
                max_block_size,
                scratch: Scratch::default(),
            },
            prev_block_last_key: vec![],
            num_entries: 0,
            data_block,
            filter_block,
            index_block: BlockBuilder::new(index_opt),
            pending: None,
            failed: None,
        }
    }

    pub fn entries(&self) -> usize {
        self.num_entries
    }

    pub fn size_estimate(&self) -> usize {
        self.data_block.size_estimate()
            + self.index_block.size_estimate()
            + self
                .filter_block
                .as_ref()
                .map_or(0, FilterBlockBuilder::size_estimate)
            + self.file.offset
            + FULL_FOOTER_LENGTH
    }

    /// Add a key to the table. The key has to sort strictly after the last one added.
    pub fn add(&mut self, key: &[u8], val: &[u8]) -> Result<()> {
        if let Some(ref e) = self.failed {
            return Err(e.clone());
        }

        let last_key = if self.data_block.entries() > 0 {
            Some(self.data_block.last_key())
        } else if !self.prev_block_last_key.is_empty() {
            Some(self.prev_block_last_key.as_slice())
        } else {
            None
        };
        if let Some(last_key) = last_key
            && self.opt.cmp.cmp(last_key, key) != Ordering::Less
        {
            return err(
                ErrorKind::InvalidArgument,
                "TableBuilder::add: keys must be added in strictly increasing order",
            );
        }

        if self.data_block.entries() > 0
            && self.data_block.size_estimate() >= self.opt.block_size
            && let Err(e) = self.write_data_block_before(key)
        {
            self.failed = Some(e.clone());
            return Err(e);
        }

        if let Err(e) = self.settle_pending(key) {
            self.failed = Some(e.clone());
            return Err(e);
        }

        if let Some(filter_block) = &mut self.filter_block {
            filter_block.add_key(key);
        }
        self.num_entries += 1;
        self.data_block.add(key, val);
        Ok(())
    }

    fn settle_pending(&mut self, next_key: &[u8]) -> Result<()> {
        let Some((last, handle)) = self.pending.take() else {
            return Ok(());
        };
        let sep = self.opt.cmp.find_shortest_sep(&last, next_key);
        if self.opt.cmp.cmp(&sep, next_key) != Ordering::Less
            || self.opt.cmp.cmp(&last, &sep) == Ordering::Greater
        {
            return err(
                ErrorKind::InvalidArgument,
                "TableBuilder: the index separator does not sort between its blocks",
            );
        }
        self.add_index_entry(&sep, handle);
        Ok(())
    }

    /// Ends the data block being built before `next_key`, as reaching the block size would.
    pub(crate) fn cut_before(&mut self, next_key: &[u8]) -> Result<()> {
        if let Some(ref e) = self.failed {
            return Err(e.clone());
        }
        if self.data_block.entries() == 0 {
            return Ok(());
        }
        self.write_data_block_before(next_key)
            .inspect_err(|e| self.failed = Some(e.clone()))
    }

    /// Ends the data block being built. If it holds exactly the entries of `block`, the block's
    /// stored bytes are written as they are instead of compressing it again. Its index entry
    /// waits for the next key, or for the end of the table.
    pub(crate) fn cut_reusing(&mut self, block: &StoredBlock) -> Result<()> {
        if let Some(ref e) = self.failed {
            return Err(e.clone());
        }
        if self.data_block.entries() == 0 {
            return Ok(());
        }
        if self.pending.is_some() {
            return err(
                ErrorKind::Internal,
                "TableBuilder: a block index entry is pending",
            );
        }
        let built = mem::replace(&mut self.data_block, BlockBuilder::new(self.opt.clone()));
        self.prev_block_last_key.clear();
        self.prev_block_last_key.extend_from_slice(built.last_key());
        let contents = built
            .finish()
            .inspect_err(|e| self.failed = Some(e.clone()))?;
        let written = if *contents == *block.contents {
            self.file.write_stored(&block.stored)
        } else {
            block_compressor(&self.opt)
                .and_then(|compressor| self.file.write_block(&contents, compressor))
        };
        let handle = written.inspect_err(|e| self.failed = Some(e.clone()))?;
        self.pending = Some((self.prev_block_last_key.clone(), handle));
        if let Some(filter_block) = &mut self.filter_block {
            filter_block
                .start_block(self.file.offset)
                .inspect_err(|e| self.failed = Some(e.clone()))?;
        }
        Ok(())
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
        let block = mem::replace(&mut self.data_block, BlockBuilder::new(self.opt.clone()));
        self.prev_block_last_key.clear();
        self.prev_block_last_key.extend_from_slice(block.last_key());
        let contents = block.finish()?;

        let handle = self
            .file
            .write_block(&contents, block_compressor(&self.opt)?)?;

        let mut handle_enc = [0_u8; BlockHandle::MAX_ENCODED_LEN];
        let encoded = handle.encode_to(&mut handle_enc);

        self.index_block.add(sep, encoded);
        if let Some(filter_block) = &mut self.filter_block {
            filter_block.start_block(self.file.offset)?;
        }

        Ok(())
    }

    fn add_index_entry(&mut self, sep: &[u8], handle: BlockHandle) {
        let mut handle_enc = [0_u8; BlockHandle::MAX_ENCODED_LEN];
        let encoded = handle.encode_to(&mut handle_enc);
        self.index_block.add(sep, encoded);
    }

    /// Appends the data blocks of a run built by [`BlockRun`], whose keys sort after everything
    /// in the table so far. A table built from runs takes no entries through `add`.
    pub(crate) fn append_run(&mut self, run: Run) -> Result<()> {
        if let Some(ref e) = self.failed {
            return Err(e.clone());
        }
        self.append_unchecked(run)
            .inspect_err(|e| self.failed = Some(e.clone()))
    }

    fn append_unchecked(&mut self, run: Run) -> Result<()> {
        if self.data_block.entries() > 0 {
            return err(
                ErrorKind::Internal,
                "TableBuilder: a run cannot follow entries added one by one",
            );
        }
        if run.entries == 0 {
            return Ok(());
        }
        if let Some((last, handle)) = self.pending.take() {
            if self.opt.cmp.cmp(&last, &run.first_key) != Ordering::Less {
                return err(
                    ErrorKind::InvalidArgument,
                    "TableBuilder: runs must be appended in strictly increasing key order",
                );
            }
            let sep = self.opt.cmp.find_shortest_sep(&last, &run.first_key);
            if self.opt.cmp.cmp(&sep, &run.first_key) != Ordering::Less
                || self.opt.cmp.cmp(&last, &sep) == Ordering::Greater
            {
                return err(
                    ErrorKind::InvalidArgument,
                    "TableBuilder: the index separator between runs is out of order",
                );
            }
            self.add_index_entry(&sep, handle);
        }
        let base = self.file.offset;
        self.file.dst.write_all(&run.bytes)?;
        let mut key = 0;
        for block in &run.blocks {
            let start = base + usize::try_from(block.handle.offset()).unwrap_or(usize::MAX);
            let handle = BlockHandle::new(start as u64, block.handle.size());
            if let Some(filter_block) = &mut self.filter_block {
                filter_block.start_block(start)?;
                while key < block.keys_end {
                    let from = match key.checked_sub(1) {
                        Some(prev) => run.key_ends.get(prev).copied(),
                        None => Some(0),
                    };
                    let range = from.zip(run.key_ends.get(key).copied());
                    let Some(stored) = range.and_then(|(from, to)| run.keys.get(from..to)) else {
                        return err(ErrorKind::Internal, "TableBuilder: a run lost its keys");
                    };
                    filter_block.add_key(stored);
                    key += 1;
                }
            }
            match &block.sep {
                Some(sep) => self.add_index_entry(sep, handle),
                None => self.pending = Some((run.last_key.clone(), handle)),
            }
        }
        self.file.offset += run.bytes.len();
        self.num_entries += run.entries;
        self.prev_block_last_key = run.last_key;
        Ok(())
    }

    #[cfg(test)]
    /// Writes the remaining blocks and the footer, flushes `dst` and returns the table size.
    pub fn finish(self) -> Result<usize> {
        self.write_tail().map(|(size, _)| size)
    }

    /// Like `finish`, but also returns the destination.
    pub fn finish_with_dst(self) -> Result<(usize, Dst)> {
        self.write_tail()
    }

    fn write_tail(mut self) -> Result<(usize, Dst)> {
        if let Some(e) = self.failed {
            return Err(e);
        }

        if let Some((last, handle)) = self.pending.take() {
            let sep = self.opt.cmp.find_short_succ(&last);
            self.add_index_entry(&sep, handle);
            if let Some(filter_block) = &mut self.filter_block {
                filter_block.start_block(self.file.offset)?;
            }
        }

        if self.data_block.entries() > 0 {
            let sep = self.opt.cmp.find_short_succ(self.data_block.last_key());
            self.write_data_block(&sep)?;
        }

        let TableBuilder {
            opt,
            mut file,
            index_block,
            filter_block,
            ..
        } = self;
        let compressor_id_pair = block_compressor(&opt)?;

        let mut meta_ix_block = BlockBuilder::new(opt.clone());
        if let Some(filter_block) = filter_block {
            let filter_key = format!("filter.{}", filter_block.filter_name());
            let fblock_handle = file.write_block(&filter_block.finish()?, None)?;

            let mut handle_enc = [0_u8; BlockHandle::MAX_ENCODED_LEN];
            let encoded = fblock_handle.encode_to(&mut handle_enc);
            meta_ix_block.add(filter_key.as_bytes(), encoded);
        }

        let meta_ix_handle = file.write_block(&meta_ix_block.finish()?, compressor_id_pair)?;

        let ix_handle = file.write_block(&index_block.finish()?, compressor_id_pair)?;

        let footer = Footer::new(meta_ix_handle, ix_handle);
        let buf = footer.encode();

        file.dst.write_all(&buf)?;
        file.offset += buf.len();
        file.dst.flush()?;
        Ok((file.offset, file.dst))
    }
}

/// The compressed data blocks of one stretch of a table, built apart from the rest so that
/// stretches can be built at the same time, and joined with [`TableBuilder::append_run`].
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
}

struct RunBlock {
    handle: BlockHandle,
    sep: Option<Vec<u8>>,
    keys_end: usize,
}

/// Builds a [`Run`]: data blocks only, compressed as the table builder would, keeping the keys a
/// filter needs and the index separators between its own blocks.
pub(crate) struct BlockRun {
    opt: Options,
    file: BlockWriter<Vec<u8>>,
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
        let max_block_size = opt.compressor_list.max_block_size();
        BlockRun {
            keys: opt
                .filter_policy
                .is_some()
                .then(|| (Vec::new(), Vec::new())),
            data_block: BlockBuilder::new(opt.clone()),
            opt,
            file: BlockWriter {
                dst: Vec::with_capacity(hint),
                offset: 0,
                max_block_size,
                scratch: Scratch::default(),
            },
            blocks: Vec::new(),
            first_key: Vec::new(),
            prev_block_last_key: Vec::new(),
            entries: 0,
        }
    }

    pub(crate) fn add(&mut self, key: &[u8], val: &[u8]) -> Result<()> {
        let last_key = if self.data_block.entries() > 0 {
            Some(self.data_block.last_key())
        } else if self.entries > 0 {
            Some(self.prev_block_last_key.as_slice())
        } else {
            None
        };
        if let Some(last_key) = last_key
            && self.opt.cmp.cmp(last_key, key) != Ordering::Less
        {
            return err(
                ErrorKind::InvalidArgument,
                "BlockRun::add: keys must be added in strictly increasing order",
            );
        }
        if self.data_block.entries() > 0 && self.data_block.size_estimate() >= self.opt.block_size {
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
        let block = mem::replace(&mut self.data_block, BlockBuilder::new(self.opt.clone()));
        self.prev_block_last_key.clear();
        self.prev_block_last_key.extend_from_slice(block.last_key());
        let contents = block.finish()?;
        let handle = self
            .file
            .write_block(&contents, block_compressor(&self.opt)?)?;
        let keys_end = self.keys.as_ref().map_or(0, |(_, ends)| ends.len());
        self.blocks.push(RunBlock {
            handle,
            sep,
            keys_end,
        });
        Ok(())
    }

    pub(crate) fn finish(mut self) -> Result<Run> {
        if self.data_block.entries() > 0 {
            self.write_block(None)?;
        }
        let (keys, key_ends) = self.keys.unwrap_or_default();
        Ok(Run {
            bytes: self.file.dst,
            blocks: self.blocks,
            keys,
            key_ends,
            first_key: self.first_key,
            last_key: self.prev_block_last_key,
            entries: self.entries,
        })
    }
}

fn block_compressor(opt: &Options) -> Result<Option<&dyn Compressor>> {
    opt.compressor
        .map(|id| opt.compressor_list.get(id.get()))
        .transpose()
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
        fn footer_arbitrary_bytes_no_panic(data in proptest::collection::vec(any::<u8>(), 0..128)) {
            let _ = Footer::decode(&data);
        }

        #[test]
        fn footer_roundtrip(
            meta_off in any::<u64>(),
            meta_sz in any::<u64>(),
            ix_off in any::<u64>(),
            ix_sz in any::<u64>(),
        ) {
            let f = Footer::new(
                BlockHandle::new(meta_off, meta_sz),
                BlockHandle::new(ix_off, ix_sz),
            );
            let buf = f.encode();

            let f2 = Footer::decode(&buf).expect("round-trip decode must succeed");
            assert_eq!(f2.meta_index.offset(), meta_off);
            assert_eq!(f2.meta_index.size(), meta_sz);
            assert_eq!(f2.index.offset(), ix_off);
            assert_eq!(f2.index.size(), ix_sz);
        }
    }
}
