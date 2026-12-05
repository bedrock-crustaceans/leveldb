use crate::options::Options;
use crate::table::block_builder::BlockBuilder;
use crate::table::blockhandle::BlockHandle;
use crate::table::filter::{InternalFilterPolicy, SharedFilterPolicy};
use crate::table::filter_block::FilterBlockBuilder;
use crate::table::format::{
    FULL_FOOTER_LENGTH, Footer, TABLE_BLOCK_CKSUM_LEN, TABLE_BLOCK_COMPRESS_LEN,
};
use crate::util::cmp::Comparator;
use crate::util::compressor::{Compressor, NO_COMPRESSION};
use crate::util::crc;
use crate::util::crc::mask_crc;
use crate::util::error::{Error, ErrorKind, Result, err};

use std::cmp::Ordering;
use std::io::Write;
use std::mem;
use std::sync::Arc;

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

    failed: Option<Error>,
}

struct BlockWriter<Dst: Write> {
    dst: Dst,
    offset: usize,
    max_block_size: usize,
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
            Some(compressor) => Some((compressor.id().get(), compressor.encode(block)?))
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
            },
            prev_block_last_key: vec![],
            num_entries: 0,
            data_block,
            filter_block,
            index_block: BlockBuilder::new(index_opt),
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

        if let Some(filter_block) = &mut self.filter_block {
            filter_block.add_key(key);
        }
        self.num_entries += 1;
        self.data_block.add(key, val);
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
