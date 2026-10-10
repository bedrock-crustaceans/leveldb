use crate::env::WritableFile;
use crate::log::mask_crc;
use crate::options::Options;
use crate::table::block_builder::BlockBuilder;
use crate::table::blockhandle::BlockHandle;
use crate::table::filter::{InternalFilterPolicy, SharedFilterPolicy};
use crate::table::filter_block::FilterBlockBuilder;
use crate::util::cmp::InternalKeyCmp;
use crate::util::compressor::{self, Compressor, NO_COMPRESSION};
use crate::util::crc;
use crate::util::error::{err, Result, Status, StatusCode};
use crate::util::key_types::InternalKey;

use std::cmp::Ordering;
use std::io::Write;
use std::mem;
use std::num::NonZeroU8;
use std::sync::Arc;

use integer_encoding::FixedIntWriter;

/// The footer without its magic number: the two block handles, zero-padded to their maximum
/// encoded length.
pub const FOOTER_LENGTH: usize = 2 * BlockHandle::MAX_ENCODED_LEN;
pub const FULL_FOOTER_LENGTH: usize = FOOTER_LENGTH + 8;
pub const MAGIC_FOOTER_NUMBER: u64 = 0xdb4775248b80fb57;
pub const MAGIC_FOOTER_ENCODED: [u8; 8] = [0x57, 0xfb, 0x80, 0x8b, 0x24, 0x75, 0x47, 0xdb];

pub const TABLE_BLOCK_COMPRESS_LEN: usize = 1;
pub const TABLE_BLOCK_CKSUM_LEN: usize = 4;

/// Footer is a helper for encoding/decoding a table footer.
#[derive(Debug, Clone, Copy)]
pub struct Footer {
    pub meta_index: BlockHandle,
    pub index: BlockHandle,
}

/// A Table footer contains a pointer to the metaindex block, another pointer to the index block,
/// and a magic number:
/// [ { table data ... , METAINDEX blockhandle, INDEX blockhandle, PADDING bytes } = 40 bytes,
/// MAGIC_FOOTER_ENCODED ]
impl Footer {
    pub fn new(metaix: BlockHandle, index: BlockHandle) -> Footer {
        Footer {
            meta_index: metaix,
            index,
        }
    }

    /// Decodes a footer from `from`. Returns None if the buffer is too short or the magic number
    /// doesn't match (i.e. the input is not a valid sstable / is corrupt). Callers translate the
    /// None into a `StatusCode::Corruption` error.
    pub fn decode(from: &[u8]) -> Option<Footer> {
        if from.len() < FULL_FOOTER_LENGTH || from[FOOTER_LENGTH..] != MAGIC_FOOTER_ENCODED {
            return None;
        }
        let (meta, metalen) = BlockHandle::decode(&from[0..])?;
        let (ix, _) = BlockHandle::decode(&from[metalen..])?;

        Some(Footer {
            meta_index: meta,
            index: ix,
        })
    }

    pub fn encode(&self, to: &mut [u8]) {
        assert!(to.len() >= FOOTER_LENGTH + 8);

        const HANDLE_LEN: usize = BlockHandle::MAX_ENCODED_LEN;
        let s1 = self
            .meta_index
            .encode_to((&mut to[..HANDLE_LEN]).try_into().unwrap());
        let s2 = self
            .index
            .encode_to((&mut to[s1..s1 + HANDLE_LEN]).try_into().unwrap());

        (s1 + s2..FOOTER_LENGTH).for_each(|i| {
            to[i] = 0;
        });
        (FOOTER_LENGTH..FULL_FOOTER_LENGTH).for_each(|i| {
            to[i] = MAGIC_FOOTER_ENCODED[i - FOOTER_LENGTH];
        });
    }
}

/// A table consists of DATA BLOCKs, META BLOCKs, a METAINDEX BLOCK, an INDEX BLOCK and a FOOTER.
///
/// DATA BLOCKs, META BLOCKs, INDEX BLOCK and METAINDEX BLOCK are built using the code in
/// the `block` module.
///
/// The FOOTER consists of a BlockHandle that points to the metaindex block, another pointing to
/// the index block, padding to fill up to 40 B and at the end the 8B magic number
/// 0xdb4775248b80fb57.
pub struct TableBuilder<Dst: Write> {
    opt: Options,
    file: BlockWriter<Dst>,

    num_entries: usize,
    prev_block_last_key: Vec<u8>,

    data_block: BlockBuilder,
    index_block: BlockBuilder,
    /// None if `opt.filter_policy` is None: the table then has no filter block.
    filter_block: Option<FilterBlockBuilder>,

    /// The first error from flushing a data block. That block's entries are lost by then, so
    /// every later `add`/`finish` returns this error rather than build a table without them.
    failed: Option<Status>,
}

/// Writes table blocks to `dst`, tracking the number of bytes written so far.
struct BlockWriter<Dst: Write> {
    dst: Dst,
    offset: usize,
}

impl<Dst: Write> BlockWriter<Dst> {
    /// Compresses `block` if worthwhile, writes it with its trailer (compression type and
    /// checksum) and returns its handle.
    fn write_block(
        &mut self,
        block: &[u8],
        (ctype, compressor): (u8, &dyn Compressor),
    ) -> Result<BlockHandle> {
        // Only keep the compressed form if it shrank the block by more than 12.5% (i.e.
        // `compressed < raw - raw/8`). Otherwise store the raw bytes with the NoCompression type
        // id, avoiding bloating incompressible blocks and paying decompression cost for no
        // benefit. This applies to any compressor, falling back to the canonical NoCompression
        // id (0) the reader dispatches on.
        let compressed = match ctype {
            NO_COMPRESSION => None,
            _ => Some(compressor.encode(block)?)
                .filter(|compressed| compressed.len() < block.len() - block.len() / 8),
        };
        let (ctype, data) = match &compressed {
            Some(compressed) => (ctype, compressed.as_slice()),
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
    pub fn new_no_filter(mut opt: Options, dst: Dst) -> TableBuilder<Dst> {
        opt.filter_policy = None;
        TableBuilder::new(opt, dst)
    }
}

/// TableBuilder is used for building a new SSTable. It groups entries into blocks,
/// calculating checksums and bloom filters.
impl<Dst: Write> TableBuilder<Dst> {
    /// Create a new table builder.
    /// The comparator in opt will be wrapped in a InternalKeyCmp, and the filter policy
    /// in an InternalFilterPolicy.
    pub fn new(mut opt: Options, dst: Dst) -> TableBuilder<Dst> {
        opt.cmp = Arc::new(InternalKeyCmp(opt.cmp.clone()));
        opt.filter_policy = opt
            .filter_policy
            .map(|policy| -> SharedFilterPolicy { Arc::new(InternalFilterPolicy::new(policy)) });
        TableBuilder::new_raw(opt, dst)
    }

    /// Like new(), but doesn't wrap the comparator in an InternalKeyCmp (for testing)
    pub fn new_raw(opt: Options, dst: Dst) -> TableBuilder<Dst> {
        // As in LevelDB, every index entry is a restart point.
        let index_opt = Options {
            block_restart_interval: 1,
            ..opt.clone()
        };
        TableBuilder {
            opt: opt.clone(),
            file: BlockWriter { dst, offset: 0 },
            prev_block_last_key: vec![],
            num_entries: 0,
            data_block: BlockBuilder::new(opt.clone()),
            filter_block: opt.filter_policy.clone().map(FilterBlockBuilder::new),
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

    /// Add a key to the table. The key as to be lexically greater or equal to the last one added.
    pub fn add(&mut self, key: InternalKey<'_>, val: &[u8]) -> Result<()> {
        if let Some(ref e) = self.failed {
            return Err(e.clone());
        }

        // Keys must be added in strictly increasing order. The DB always feeds keys in memtable
        // iteration order, so an out-of-order key indicates a programming bug rather than corrupt
        // external data. Since `add` already returns a Result, this is surfaced as an error instead
        // of panicking in release builds.
        // The last key added is the current data block's last key (if it has entries), otherwise
        // the last key of the previous block.
        let last_key = if self.data_block.entries() > 0 {
            Some(self.data_block.last_key())
        } else if !self.prev_block_last_key.is_empty() {
            Some(self.prev_block_last_key.as_slice())
        } else {
            None
        };
        if let Some(last_key) = last_key {
            if self.opt.cmp.cmp(last_key, key) != Ordering::Less {
                return err(
                    StatusCode::InvalidArgument,
                    "TableBuilder::add: keys must be added in strictly increasing order",
                );
            }
        }

        // LevelDB flushes right after the add that fills a block; this does it before the next
        // add instead, as the separator needs the next key.
        if self.data_block.entries() > 0 && self.data_block.size_estimate() >= self.opt.block_size {
            if let Err(e) = self.write_data_block(key) {
                self.failed = Some(e.clone());
                return Err(e);
            }
        }

        if let Some(filter_block) = &mut self.filter_block {
            filter_block.add_key(key);
        }
        self.num_entries += 1;
        self.data_block.add(key, val);
        Ok(())
    }

    /// Writes the current data block and its index entry, where `next_key` is the first key of
    /// the next block, and starts a new data block.
    fn write_data_block(&mut self, next_key: InternalKey<'_>) -> Result<()> {
        let block = mem::replace(&mut self.data_block, BlockBuilder::new(self.opt.clone()));
        let sep = self.opt.cmp.find_shortest_sep(block.last_key(), next_key);
        self.prev_block_last_key = Vec::from(block.last_key());
        let contents = block.finish();

        let handle = self
            .file
            .write_block(&contents, block_compressor(&self.opt)?)?;

        let mut handle_enc = [0_u8; BlockHandle::MAX_ENCODED_LEN];
        let enc_len = handle.encode_to(&mut handle_enc);

        self.index_block.add(&sep, &handle_enc[0..enc_len]);
        if let Some(filter_block) = &mut self.filter_block {
            filter_block.start_block(self.file.offset);
        }

        Ok(())
    }

    /// Writes the remaining blocks and the footer, flushes `dst` and returns the table size.
    pub fn finish(self) -> Result<usize> {
        self.write_tail().map(|(size, _)| size)
    }

    /// Like `finish`, but also returns the destination.
    fn write_tail(mut self) -> Result<(usize, Dst)> {
        if let Some(e) = self.failed {
            return Err(e);
        }

        // If there's a pending data block, write it
        if self.data_block.entries() > 0 {
            // Find a key reliably past the last key
            let key_past_last = self.opt.cmp.find_short_succ(self.data_block.last_key());
            self.write_data_block(&key_past_last)?;
        }

        let TableBuilder {
            opt,
            mut file,
            index_block,
            filter_block,
            ..
        } = self;
        let compressor_id_pair = block_compressor(&opt)?;

        // Write the filter block, if any, and add it to the metaindex block.
        let mut meta_ix_block = BlockBuilder::new(opt.clone());
        if let Some(filter_block) = filter_block {
            let filter_key = format!("filter.{}", filter_block.filter_name());
            let fblock_handle = file.write_block(
                &filter_block.finish(),
                (NO_COMPRESSION, &compressor::NoneCompressor),
            )?;

            let mut handle_enc = [0_u8; BlockHandle::MAX_ENCODED_LEN];
            let enc_len = fblock_handle.encode_to(&mut handle_enc);
            meta_ix_block.add(filter_key.as_bytes(), &handle_enc[0..enc_len]);
        }

        // write metaindex block
        let meta_ix_handle = file.write_block(&meta_ix_block.finish(), compressor_id_pair)?;

        // write index block
        let ix_handle = file.write_block(&index_block.finish(), compressor_id_pair)?;

        // write footer.
        let footer = Footer::new(meta_ix_handle, ix_handle);
        let mut buf = [0; FULL_FOOTER_LENGTH];
        footer.encode(&mut buf);

        file.dst.write_all(&buf)?;
        file.offset += buf.len();
        file.dst.flush()?;
        Ok((file.offset, file.dst))
    }
}

/// The compression type and compressor that `opt` writes table blocks with.
fn block_compressor(opt: &Options) -> Result<(u8, &dyn Compressor)> {
    let id = opt.compressor.map_or(NO_COMPRESSION, NonZeroU8::get);
    Ok((id, opt.compressor_list.get(id)?))
}

impl<Dst: WritableFile> TableBuilder<Dst> {
    /// Like [`finish`](Self::finish), but also syncs the table to durable storage, as required
    /// before a version edit may reference it.
    pub fn finish_and_sync(self) -> Result<usize> {
        let (size, mut dst) = self.write_tail()?;
        dst.sync()?;
        Ok(size)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    use crate::table::blockhandle::BlockHandle;
    use crate::util::compressor::CompressorId;

    #[test]
    fn test_footer() {
        let f = Footer::new(BlockHandle::new(44, 4), BlockHandle::new(55, 5));
        let mut buf = [0; 48];
        f.encode(&mut buf[..]);

        let f2 = Footer::decode(&buf).unwrap();
        assert_eq!(f2.meta_index.offset(), 44);
        assert_eq!(f2.meta_index.size(), 4);
        assert_eq!(f2.index.offset(), 55);
        assert_eq!(f2.index.size(), 5);
    }

    #[test]
    fn test_footer_decode_corrupt() {
        // Too-short buffer must not panic and must return None.
        assert!(Footer::decode(&[]).is_none());
        assert!(Footer::decode(&[0u8; FULL_FOOTER_LENGTH - 1]).is_none());

        // Correct length but wrong magic number must return None, not panic.
        let f = Footer::new(BlockHandle::new(44, 4), BlockHandle::new(55, 5));
        let mut buf = [0; FULL_FOOTER_LENGTH];
        f.encode(&mut buf[..]);
        // Corrupt the magic.
        buf[FULL_FOOTER_LENGTH - 1] ^= 0xff;
        assert!(Footer::decode(&buf).is_none());
    }

    #[test]
    fn test_table_builder() {
        let mut d = Vec::with_capacity(512);
        let mut opt = options::for_test();
        opt.block_restart_interval = 3;
        opt.compressor = Some(compressor::SnappyCompressor::ID);
        let mut b = TableBuilder::new_raw(opt, &mut d);

        let data = [
            ("abc", "def"),
            ("abe", "dee"),
            ("bcd", "asa"),
            ("dcc", "a00"),
        ];
        let data2 = [
            ("abd", "def"),
            ("abf", "dee"),
            ("ccd", "asa"),
            ("dcd", "a00"),
        ];

        for i in 0..data.len() {
            b.add(data[i].0.as_bytes(), data[i].1.as_bytes()).unwrap();
            b.add(data2[i].0.as_bytes(), data2[i].1.as_bytes()).unwrap();
        }

        let estimate = b.size_estimate();

        assert_eq!(143, estimate);

        let actual = b.finish().unwrap();
        // The small data block does not compress by more than 12.5%, so the builder falls back to
        // storing it uncompressed (NoCompression), producing a slightly smaller table than if the
        // (bloated) snappy output were kept.
        assert_eq!(221, actual);
    }

    // Number of data blocks flushed so far (each one has an index entry).
    fn flushed_blocks<W: Write>(b: &TableBuilder<W>) -> usize {
        b.index_block.entries()
    }

    #[test]
    fn test_table_builder_flushes_at_block_size() {
        let mut opt = options::for_test();
        opt.compressor = None;
        // A block holding the single entry "a" -> "" is 12 bytes: a 4-byte entry, one 4-byte
        // restart point and the 4-byte restart count.
        opt.block_size = 12;
        let mut d = Vec::new();
        let mut b = TableBuilder::new_raw(opt, &mut d);
        for k in [b"a", b"b", b"c"] {
            b.add(k, b"").unwrap();
        }
        assert_eq!(flushed_blocks(&b), 2);
    }

    #[test]
    fn test_table_builder_never_flushes_an_empty_block() {
        let mut opt = options::for_test();
        // Smaller than even an empty block's size estimate.
        opt.block_size = 1;
        let mut d = Vec::new();
        let mut b = TableBuilder::new_raw(opt, &mut d);
        for k in [b"a", b"b", b"c"] {
            b.add(k, b"").unwrap();
        }
        assert_eq!(flushed_blocks(&b), 2);
        assert_eq!(b.data_block.entries(), 1);
    }

    // A writer that accepts at most 7 bytes per `write` call, as `Write` allows.
    struct ShortWriter(Vec<u8>);
    impl Write for ShortWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            let n = buf.len().min(7);
            self.0.extend_from_slice(&buf[..n]);
            Ok(n)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn test_table_builder_writes_whole_footer_on_short_writes() {
        let mut w = ShortWriter(Vec::new());
        let mut b = TableBuilder::new_raw(options::for_test(), &mut w);
        b.add(b"abc", b"def").unwrap();
        let size = b.finish().unwrap();

        assert_eq!(size, w.0.len());
        assert!(Footer::decode(&w.0[size - FULL_FOOTER_LENGTH..]).is_some());
    }

    // A writer whose first `write` call fails and whose later calls succeed.
    struct FailOnceWriter {
        failed: bool,
        written: Vec<u8>,
    }
    impl Write for FailOnceWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if !self.failed {
                self.failed = true;
                return Err(std::io::Error::other("injected write failure"));
            }
            self.written.extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn test_table_builder_reports_write_error_on_later_calls() {
        let mut opt = options::for_test();
        opt.block_size = 1;
        let mut w = FailOnceWriter {
            failed: false,
            written: Vec::new(),
        };
        let mut b = TableBuilder::new_raw(opt, &mut w);
        b.add(b"a", b"").unwrap();
        // Flushes the block holding "a", whose write fails.
        let first = b.add(b"b", b"").unwrap_err();
        assert_eq!(first.code, StatusCode::IOError);

        // The block holding "a" is lost, so the builder must keep failing instead of writing a
        // table that silently lacks it, even though the writer has recovered.
        assert_eq!(b.add(b"c", b"").unwrap_err(), first);
        // Must not panic after a failure.
        let _ = b.size_estimate();
        assert_eq!(b.finish().unwrap_err(), first);
        assert!(w.written.is_empty());
    }

    /// Pins the exact bytes of a small table (several snappy-compressed and uncompressed data
    /// blocks, a bloom filter block, the metaindex and index blocks and the footer) so refactors
    /// of the builder cannot silently change the on-disk format.
    #[test]
    fn test_table_builder_golden_bytes() {
        let mut opt = options::for_test();
        opt.block_size = 64;
        opt.block_restart_interval = 2;
        opt.compressor = Some(compressor::SnappyCompressor::ID);
        let mut d = Vec::new();
        let mut b = TableBuilder::new_raw(opt, &mut d);
        // A fixed LCG, so the incompressible values are the same on every run.
        let mut state = 1u32;
        let mut next_byte = move || {
            state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            (state >> 16) as u8
        };
        for i in 0..12u8 {
            let key = format!("key{:03}", i * 7);
            // Each data block holds two entries. Alternate pairs carry highly compressible or
            // pseudo-random values, so some data blocks are stored snappy-compressed and the
            // others fall back to NoCompression.
            let val: Vec<u8> = if i % 4 < 2 {
                vec![b'a' + i; 40]
            } else {
                (0..40).map(|_| next_byte()).collect()
            };
            b.add(key.as_bytes(), &val).unwrap();
        }
        let size = b.finish().unwrap();
        assert_eq!(size, d.len());

        let hex: String = d.iter().map(|b| format!("{:02x}", b)).collect();
        assert_eq!(hex, GOLDEN_TABLE_HEX);
    }

    const GOLDEN_TABLE_HEX: &str = "\
        65240006286b6579303030619a01001005012837629a01001c000000000100000001b17801920006\
        286b6579303134c67e816b4bfbe2fb54f6bddf7c1ce18701bf31de56720f4767668759aa883c59ea\
        56137bd285a1d804022832313c54552f37ae655bda027998cce31a768e5fd9998f1f3f36ee43784d\
        0dfabea6dae4868edc296d4e000000000100000000a90a4bbb66240006286b6579303238659a0100\
        140402283335669a01001c000000000100000001f162ffa90006286b6579303432ff56e17020fb8f\
        b1580590c509dc53cdaa3b489952d3529d069feab5c206139849b2011eac328831050128399c5246\
        9571368f57f6391d16fa8874f5987c175c41bb6d718e0f7059c7011b2f333d91c01da50d0d000000\
        000100000000e366e6c766240006286b6579303536699a01001404022836336a9a01001c00000000\
        0100000001188c88810006286b6579303730ab338d7e5e8f3ee66874a63ab1c39311a864c7dbcae0\
        60e1f3bf090067a2e325a0213187d562c5a8050128374f7e2e096b949fb06da99e5a0b467080b6cf\
        470ca6a52ad8acfba0ebb779247223924880c5a6a785000000000100000000e19f131320aa22db52\
        3d5d07204cf8f72854250600000000100000000b009a557a9e00220366696c7465722e6c6576656c\
        64622e4275696c74696e426c6f6f6d46696c74657232b3031900000000010000000052a0db386228\
        0006026b657930303800210d0b183232266600060301161033369101220d0c10343ab801650d0c0c\
        3634a2021118803738c90265000000000b00000016000000220000002e0000003a00000006000000\
        013512b912d103308604520000000000000000000000000000000000000000000000000000000000\
        000000000057fb808b247547db";

    #[test]
    fn test_bad_input() {
        let mut d = Vec::with_capacity(512);
        let mut opt = options::for_test();
        opt.block_restart_interval = 3;
        let mut b = TableBuilder::new_raw(opt, &mut d);

        // Out-of-order keys (here, two equal consecutive keys) must return an error rather than
        // panicking in release builds.
        b.add(b"abc", b"def").unwrap();
        let result = b.add(b"abc", b"dee");
        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err().code,
            crate::util::error::StatusCode::InvalidArgument
        );
    }
}

#[cfg(test)]
mod proptests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// Arbitrary bytes fed to Footer::decode must return Some or None, never panic.
        #[test]
        fn footer_arbitrary_bytes_no_panic(data in proptest::collection::vec(any::<u8>(), 0..128)) {
            // Must not panic; result is either Some(footer) or None.
            let _ = Footer::decode(&data);
        }

        /// A correctly encoded footer must round-trip through decode.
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
            let mut buf = [0u8; FULL_FOOTER_LENGTH];
            f.encode(&mut buf);

            let f2 = Footer::decode(&buf).expect("round-trip decode must succeed");
            assert_eq!(f2.meta_index.offset(), meta_off);
            assert_eq!(f2.meta_index.size(), meta_sz);
            assert_eq!(f2.index.offset(), ix_off);
            assert_eq!(f2.index.size(), ix_sz);
        }
    }
}
