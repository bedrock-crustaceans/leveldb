use crate::Result;
use crate::table::filter::{self, BloomPolicy, FilterPolicy};
use crate::util::cmp::{Cmp, Comparator};
use crate::util::compressor::{self, Compressor};
use crate::{Error, ErrorKind};

use std::default::Default;
use std::fmt;
use std::num::NonZeroU8;
use std::sync::Arc;
use std::time::Duration;

const KB: usize = 1 << 10;
const MB: usize = KB * KB;

const BLOCK_MAX_SIZE: usize = 4 * KB;
const BLOCK_CACHE_CAPACITY: usize = 8 * MB;
const INLINE_DECODE_LIMIT: usize = 8 * KB;
const WRITE_BUFFER_SIZE: usize = 4 * MB;

/// How hard the database tries to make its files survive a crash of the operating system or a
/// power loss. See [`Options::durability`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Durability {
    /// LevelDB behaviour: tables, the MANIFEST and `CURRENT` are synced before they are relied on,
    /// and the write-ahead log is synced for writes that ask for it.
    #[default]
    Full,
    /// No fsync anywhere, and the `sync` flag of a write is ignored. Data is safe against a crash
    /// of the process, because the operating system still holds it, but not against a crash of the
    /// operating system or a power loss: recent writes can be lost, and the database can be left
    /// pointing at incomplete tables, so it may need `repair` afterwards.
    None,
}

/// Options contains general parameters for a LevelDB instance. It is a builder: start from
/// `Options::default()` and chain the setters. The defaults are defined in the `Default`
/// implementation.
///
/// ```
/// # use leveldb::Options;
/// let options = Options::default()
///     .create_if_missing(true)
///     .write_buffer_size(8 << 20)
///     .bloom_filter(10);
/// ```
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone)]
pub struct Options {
    pub(crate) cmp: Comparator,
    pub(crate) label: Option<Arc<str>>,
    pub(crate) instance_tag: u64,
    pub(crate) create_if_missing: bool,
    pub(crate) error_if_exists: bool,
    pub(crate) paranoid_checks: bool,
    pub(crate) verify_checksums: bool,
    pub(crate) inline_reads: bool,
    pub(crate) write_buffer_size: usize,
    pub(crate) max_open_files: usize,
    pub(crate) max_file_size: usize,
    pub(crate) block_cache_capacity: usize,
    pub(crate) block_size: usize,
    pub(crate) inline_decode_limit: usize,
    pub(crate) flush_parts: usize,
    pub(crate) compaction_parts: usize,
    pub(crate) block_restart_interval: usize,
    pub(crate) compressor: Option<NonZeroU8>,

    pub(crate) compressor_list: Arc<CompressorList>,
    pub(crate) reuse_logs: bool,
    pub(crate) reuse_manifest: bool,
    pub(crate) filter_policy: Option<filter::SharedFilterPolicy>,
    pub(crate) durability: Durability,
    pub(crate) sync_each_chunk: bool,
    pub(crate) max_queued_write_bytes: usize,
    pub(crate) max_iterators: usize,
    pub(crate) max_snapshots: usize,
    pub(crate) lock_retry: Duration,
    pub(crate) l0_compaction_trigger: usize,
    pub(crate) l0_slowdown_writes_trigger: usize,
    pub(crate) l0_stop_writes_trigger: usize,
    pub(crate) level_base_bytes: usize,
    pub(crate) level_size_multiplier: usize,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            cmp: Comparator::Bytewise,
            label: None,
            instance_tag: 0,
            create_if_missing: false,
            error_if_exists: false,
            paranoid_checks: false,
            verify_checksums: false,
            inline_reads: false,
            write_buffer_size: WRITE_BUFFER_SIZE,
            max_open_files: 1000,
            max_file_size: 2 << 20,
            block_cache_capacity: BLOCK_CACHE_CAPACITY,
            block_size: BLOCK_MAX_SIZE,
            inline_decode_limit: INLINE_DECODE_LIMIT,
            flush_parts: 1,
            compaction_parts: 1,
            block_restart_interval: 16,
            compressor: Some(compressor::SnappyCompressor::ID),
            compressor_list: Arc::new(CompressorList::default()),
            reuse_logs: false,
            reuse_manifest: false,
            filter_policy: None,
            durability: Durability::Full,
            sync_each_chunk: false,
            max_queued_write_bytes: 64 << 20,
            max_iterators: 1 << 16,
            max_snapshots: 1 << 16,
            lock_retry: Duration::from_millis(100),
            l0_compaction_trigger: 4,
            l0_slowdown_writes_trigger: 8,
            l0_stop_writes_trigger: 12,
            level_base_bytes: 10 * MB,
            level_size_multiplier: 10,
        }
    }
}

impl Options {
    /// Sets the comparator that orders keys. A database must always be opened with the
    /// comparator it was created with.
    #[must_use]
    pub fn comparator(mut self, comparator: impl Cmp + 'static) -> Options {
        self.cmp = Comparator::new(comparator);
        self
    }

    /// Creates the database if it does not exist; otherwise opening a missing database fails.
    /// Defaults to `false`.
    ///
    /// A database exists when its directory has a `CURRENT` file. As in LevelDB, creating one
    /// replays any write-ahead logs already in the directory and deletes tables and MANIFESTs
    /// left without a `CURRENT`, such as those of an interrupted first open. Repair a database
    /// that lost its `CURRENT` instead of opening it, or its tables are lost.
    #[must_use]
    pub fn create_if_missing(mut self, create_if_missing: bool) -> Options {
        self.create_if_missing = create_if_missing;
        self
    }

    /// Makes opening fail with `AlreadyExists` if the database already exists.
    #[must_use]
    pub fn error_if_exists(mut self, error_if_exists: bool) -> Options {
        self.error_if_exists = error_if_exists;
        self
    }

    /// Makes corruption found while replaying the write-ahead log at open, or while reading
    /// tables during compaction, an error instead of being skipped.
    #[must_use]
    pub fn paranoid_checks(mut self, paranoid_checks: bool) -> Options {
        self.paranoid_checks = paranoid_checks;
        self
    }

    /// Verifies the CRC of every block read from a table before the block is used. Defaults to
    /// `false`, as in LevelDB.
    #[must_use]
    pub fn verify_checksums(mut self, verify_checksums: bool) -> Options {
        self.verify_checksums = verify_checksums;
        self
    }

    /// Sets the bytes of data the in-memory table holds before it is written out to a table,
    /// clipped to 512 bytes through 1 GiB.
    #[must_use]
    pub fn write_buffer_size(mut self, write_buffer_size: usize) -> Options {
        self.write_buffer_size = write_buffer_size;
        self
    }

    /// Sets the open file budget, clipped to `[74, 50000]` when the database is opened.
    #[must_use]
    pub fn max_open_files(mut self, max_open_files: usize) -> Options {
        self.max_open_files = max_open_files;
        self
    }

    /// The queued write byte limit as set by [`max_queued_write_bytes`](Options::max_queued_write_bytes).
    #[must_use]
    pub fn max_queued_write_bytes_limit(&self) -> usize {
        self.max_queued_write_bytes
    }

    /// The open file budget as set, before it is clipped when the database is opened.
    #[must_use]
    pub fn max_open_files_limit(&self) -> usize {
        self.max_open_files
    }

    /// Sets the size in bytes at which compaction starts a new table, clipped to 512 bytes
    /// through 1 GiB.
    #[must_use]
    pub fn max_file_size(mut self, max_file_size: usize) -> Options {
        self.max_file_size = max_file_size;
        self
    }

    /// Sets the byte budget of the block cache; 0 disables block caching.
    #[must_use]
    pub fn block_cache_capacity(mut self, block_cache_capacity: usize) -> Options {
        self.block_cache_capacity = block_cache_capacity;
        self
    }

    /// Sets the uncompressed size in bytes at which a table closes a data block, clipped to 64
    /// bytes through 4 MiB.
    #[must_use]
    pub fn block_size(mut self, block_size: usize) -> Options {
        self.block_size = block_size;
        self
    }

    /// Sets the stored block size below which decoding runs inline in the engine instead of as a
    /// [`Job`](crate::engine::Job), 8 KiB by default. A compressed block counts its stored size
    /// times the [decode weight](Compressor::decode_weight) of its compressor, 1 for Snappy and 8
    /// for deflate, as inflating costs about as much as handling the larger block it expands to.
    /// [`Options::decode_weight`] changes a compressor's weight.
    #[must_use]
    pub fn inline_decode_limit(mut self, inline_decode_limit: usize) -> Options {
        self.inline_decode_limit = inline_decode_limit;
        self
    }

    /// Overrides the decode weight of the compressor registered under `id`, see
    /// [`Compressor::decode_weight`]. The engine decodes a stored block inline when its size
    /// times this weight is at most [`inline_decode_limit`](Options::inline_decode_limit), so
    /// with the default limit of 8 KiB and a weight of 8, blocks up to 1 KiB decode inline, and
    /// with a weight of 1, blocks up to 8 KiB do. Blocks stored without compression weigh 1.
    /// Applies to ids registered before or after this call.
    #[must_use]
    pub fn decode_weight(mut self, id: NonZeroU8, weight: usize) -> Options {
        Arc::make_mut(&mut self.compressor_list).set_weight(id, weight);
        self
    }

    /// Splits each memtable flush into up to `parts` jobs over separate key ranges, which build
    /// their compressed blocks at the same time when the host runs jobs in parallel, and a job
    /// that joins them, one part per step, into the one table a flush writes. 1, the default,
    /// builds the table in a single job; 0 is treated as 1 and values above 16 as 16.
    #[must_use]
    pub fn flush_parts(mut self, parts: usize) -> Options {
        self.flush_parts = parts.clamp(1, 16);
        self
    }

    /// Splits each compaction into up to `parts` jobs over separate key ranges, which merge and
    /// compress at the same time when the host runs jobs in parallel. A compaction is split only
    /// into parts of at least [`max_file_size`](Options::max_file_size) input each. 1, the default,
    /// merges in a single job; 0 is treated as 1 and values above 16 as 16.
    #[must_use]
    pub fn compaction_parts(mut self, parts: usize) -> Options {
        self.compaction_parts = parts.clamp(1, 16);
        self
    }

    /// Sets the number of keys between restart points in a block; 0 is treated as 1.
    #[must_use]
    pub fn block_restart_interval(mut self, block_restart_interval: usize) -> Options {
        self.block_restart_interval = block_restart_interval;
        self
    }

    /// Appends to the last write-ahead log found at open instead of starting a new one, if every
    /// record of it replayed cleanly.
    #[must_use]
    pub fn reuse_logs(mut self, reuse_logs: bool) -> Options {
        self.reuse_logs = reuse_logs;
        self
    }

    /// Appends to the existing MANIFEST at open instead of writing a new one, while it is smaller
    /// than `max_file_size`.
    #[must_use]
    pub fn reuse_manifest(mut self, reuse_manifest: bool) -> Options {
        self.reuse_manifest = reuse_manifest;
        self
    }

    /// Sets whether the engine asks for fsyncs at all. Defaults to [`Durability::Full`].
    #[must_use]
    pub fn durability(mut self, durability: Durability) -> Options {
        self.durability = durability;
        self
    }

    /// Advanced. Syncs a table after every 256 KiB chunk appended to it instead of once at the end.
    #[must_use]
    pub fn sync_each_chunk(mut self, sync_each_chunk: bool) -> Options {
        self.sync_each_chunk = sync_each_chunk;
        self
    }

    /// Sets the bytes of writes that may wait to be applied before a new write fails with
    /// [`ErrorKind::Busy`](crate::ErrorKind::Busy).
    #[must_use]
    pub fn max_queued_write_bytes(mut self, max_queued_write_bytes: usize) -> Options {
        self.max_queued_write_bytes = max_queued_write_bytes;
        self
    }

    /// Marks table reads [`IoClass::Inline`](crate::engine::IoClass::Inline), so a host runs
    /// them on the thread that drives the engine instead of handing them to a pool. Every read
    /// the engine asks for already missed its block cache, so this only pays off when the
    /// operating system's page cache holds the database, or with memory-mapped tables. A read
    /// from disk then blocks every other request: in the tokio host's `cold_reads` example on
    /// Linux, 16 readers do 3-4x more reads per second with a warm page cache and 6x fewer with
    /// a cold one, while a writer's p99 grows from about 2 ms to about 20 ms. Defaults to
    /// `false`.
    #[must_use]
    pub fn inline_reads(mut self, inline_reads: bool) -> Options {
        self.inline_reads = inline_reads;
        self
    }

    /// Sets how many iterators may be open at once.
    #[must_use]
    pub fn max_iterators(mut self, max_iterators: usize) -> Options {
        self.max_iterators = max_iterators;
        self
    }

    /// Sets how many snapshots may be live at once.
    #[must_use]
    pub fn max_snapshots(mut self, max_snapshots: usize) -> Options {
        self.max_snapshots = max_snapshots;
        self
    }

    /// Sets how long opening retries while the database lock is held before failing with
    /// [`ErrorKind::Locked`](crate::ErrorKind::Locked).
    #[must_use]
    pub fn lock_retry(mut self, lock_retry: Duration) -> Options {
        self.lock_retry = lock_retry;
        self
    }

    /// Sets the number of level-0 files at which a compaction of level 0 becomes due. Lower values
    /// favor reads and cost write amplification. Defaults to 4.
    #[must_use]
    pub fn l0_compaction_trigger(mut self, files: usize) -> Options {
        self.l0_compaction_trigger = files;
        self
    }

    /// Sets the number of level-0 files at which each write is delayed by a millisecond. Must be at
    /// least the compaction trigger. Defaults to 8.
    #[must_use]
    pub fn l0_slowdown_writes_trigger(mut self, files: usize) -> Options {
        self.l0_slowdown_writes_trigger = files;
        self
    }

    /// Sets the number of level-0 files at which writes stop until a compaction reduces them. Must
    /// be at least the slowdown trigger. Defaults to 12.
    #[must_use]
    pub fn l0_stop_writes_trigger(mut self, files: usize) -> Options {
        self.l0_stop_writes_trigger = files;
        self
    }

    /// Sets the target size in bytes of level 1. Larger values lower write amplification and make
    /// compactions larger. Must be above 0. Defaults to 10 MiB.
    #[must_use]
    pub fn level_base_bytes(mut self, bytes: usize) -> Options {
        self.level_base_bytes = bytes;
        self
    }

    /// Sets the factor by which each level's target size exceeds the previous one's. Must be at
    /// least 2. Defaults to 10.
    #[must_use]
    pub fn level_size_multiplier(mut self, multiplier: usize) -> Options {
        self.level_size_multiplier = multiplier;
        self
    }

    /// Sets the filter policy that builds a filter block for each table, so reads can skip data
    /// blocks that cannot hold a key. There is none by default, as in LevelDB.
    #[must_use]
    pub fn filter_policy(mut self, policy: impl FilterPolicy + 'static) -> Options {
        self.filter_policy = Some(Arc::new(policy));
        self
    }

    /// Uses a [`BloomPolicy`] with `bits_per_key` bits per key as the filter policy.
    ///
    /// Ten bits per key, the usual choice, lets a lookup skip about 99% of the tables that lack its
    /// key, which saves a block read per level in a database with several levels, at the cost of
    /// 10 bits per key on disk and in the cache.
    #[must_use]
    pub fn bloom_filter(self, bits_per_key: u32) -> Options {
        self.filter_policy(BloomPolicy::new(bits_per_key))
    }

    /// Writes tables without a filter block and ignores the filter blocks of existing tables, as a
    /// null `filter_policy` does in LevelDB.
    #[must_use]
    pub fn no_filter(mut self) -> Options {
        self.filter_policy = None;
        self
    }

    /// Makes `compressor` available for reading table blocks stored under its id, without
    /// selecting it for writing. A compressor already registered under that id is replaced.
    #[must_use]
    pub fn register_compressor(mut self, compressor: impl Compressor + 'static) -> Options {
        Arc::make_mut(&mut self.compressor_list).set(compressor);
        self
    }

    /// Registers `compressor` and writes new table blocks with it. Blocks are read with whichever
    /// compressor their stored id names, regardless of this setting.
    ///
    /// ```
    /// # use leveldb::{compressor::SnappyCompressor, Options};
    /// let options = Options::default().compressor(SnappyCompressor);
    /// ```
    #[must_use]
    pub fn compressor(mut self, compressor: impl Compressor + 'static) -> Options {
        let id = compressor.id();
        Arc::make_mut(&mut self.compressor_list).set(compressor);
        self.compressor = Some(id);
        self
    }

    /// Sets the largest size, in bytes, a compressed table block may decompress to. Reads refuse
    /// a compressed block that would decompress to more, which bounds the memory a damaged block
    /// can claim, and tables store any longer block uncompressed so they can always be read back.
    /// Defaults to [`DEFAULT_MAX_BLOCK_SIZE`](compressor::DEFAULT_MAX_BLOCK_SIZE). Raise it to
    /// read tables that another implementation wrote with larger compressed blocks.
    #[must_use]
    pub fn max_block_size(mut self, bytes: usize) -> Options {
        Arc::make_mut(&mut self.compressor_list).max_block_size = bytes;
        self
    }

    /// Stores new table blocks uncompressed. Registered compressors still
    /// read existing blocks.
    #[must_use]
    pub fn no_compression(mut self) -> Options {
        self.compressor = None;
        self
    }

    /// Names the database in the `db` field of the `leveldb` tracing span, so several databases
    /// in one process stay distinguishable. The hosts that open a path use the path unless a
    /// label is set.
    #[must_use]
    pub fn label(mut self, label: impl AsRef<str>) -> Options {
        self.label = Some(Arc::from(label.as_ref()));
        self
    }

    /// Sets the label unless one is already set. The hosts that open a path call it with the
    /// path.
    #[must_use]
    pub fn default_label(self, label: impl AsRef<str>) -> Options {
        if self.label.is_some() {
            return self;
        }
        self.label(label)
    }

    /// Tags the database instance, so a snapshot taken from one database is refused by another
    /// with `InvalidArgument` instead of reading at a sequence number the other never pinned.
    /// Give each database open in the process its own nonzero tag; the hosts do. Defaults to
    /// 0, which tells databases apart only by the snapshots each has live.
    #[must_use]
    pub fn instance_tag(mut self, tag: u64) -> Options {
        self.instance_tag = tag;
        self
    }

    /// Sets the instance tag unless one is already set. The hosts call it with a tag of their
    /// own for each database they open.
    #[must_use]
    pub fn default_instance_tag(self, tag: u64) -> Options {
        if self.instance_tag != 0 {
            return self;
        }
        self.instance_tag(tag)
    }

    pub(crate) fn sanitized(self) -> Result<Options> {
        let mut opt = self;
        if let Some(id) = opt
            .compressor
            .filter(|&id| !opt.compressor_list.contains(id))
        {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                &format!("compressor id {id} is not registered in compressor_list"),
            ));
        }
        if opt.l0_compaction_trigger == 0
            || opt.l0_slowdown_writes_trigger < opt.l0_compaction_trigger
            || opt.l0_stop_writes_trigger < opt.l0_slowdown_writes_trigger
        {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "level-0 triggers must satisfy 0 < compaction <= slowdown <= stop",
            ));
        }
        if opt.level_base_bytes == 0 || opt.level_size_multiplier < 2 {
            return Err(Error::new(
                ErrorKind::InvalidArgument,
                "level_base_bytes must be above 0 and level_size_multiplier at least 2",
            ));
        }
        opt.max_open_files = opt
            .max_open_files
            .clamp(64 + NUM_NON_TABLE_CACHE_FILES, 50_000);
        opt.block_restart_interval = opt.block_restart_interval.max(1);
        opt.write_buffer_size = opt.write_buffer_size.clamp(512, 1 << 30);
        opt.max_file_size = opt.max_file_size.clamp(512, 1 << 30);
        opt.block_size = opt.block_size.clamp(64, 4 << 20);
        Ok(opt)
    }
}

impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("cmp", &self.cmp.id())
            .field("label", &self.label)
            .field("create_if_missing", &self.create_if_missing)
            .field("error_if_exists", &self.error_if_exists)
            .field("paranoid_checks", &self.paranoid_checks)
            .field("verify_checksums", &self.verify_checksums)
            .field("inline_reads", &self.inline_reads)
            .field("write_buffer_size", &self.write_buffer_size)
            .field("max_open_files", &self.max_open_files)
            .field("max_file_size", &self.max_file_size)
            .field("block_cache_capacity", &self.block_cache_capacity)
            .field("block_size", &self.block_size)
            .field("inline_decode_limit", &self.inline_decode_limit)
            .field("flush_parts", &self.flush_parts)
            .field("compaction_parts", &self.compaction_parts)
            .field("block_restart_interval", &self.block_restart_interval)
            .field("compressor", &self.compressor)
            .field("compressor_list", &self.compressor_list)
            .field(
                "filter_policy",
                &self.filter_policy.as_ref().map(|policy| policy.name()),
            )
            .field("durability", &self.durability)
            .field("sync_each_chunk", &self.sync_each_chunk)
            .field("max_queued_write_bytes", &self.max_queued_write_bytes)
            .field("max_iterators", &self.max_iterators)
            .field("max_snapshots", &self.max_snapshots)
            .field("lock_retry", &self.lock_retry)
            .field("l0_compaction_trigger", &self.l0_compaction_trigger)
            .field(
                "l0_slowdown_writes_trigger",
                &self.l0_slowdown_writes_trigger,
            )
            .field("l0_stop_writes_trigger", &self.l0_stop_writes_trigger)
            .field("level_base_bytes", &self.level_base_bytes)
            .field("level_size_multiplier", &self.level_size_multiplier)
            .finish_non_exhaustive()
    }
}

/// Options for a single read: [`Request::Get`](crate::engine::Request::Get),
/// [`Request::GetSnapshot`](crate::engine::Request::GetSnapshot) and
/// [`Request::NewIterator`](crate::engine::Request::NewIterator).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReadOptions {
    /// Makes the read see every write submitted before it. A write is applied only once it is
    /// logged, so by default a read submitted right after a write may still miss it. With this
    /// set, a read submitted while writes are queued or in flight waits, in submission order,
    /// until those writes are applied. Defaults to `false`.
    pub wait_for_pending_writes: bool,
    /// Verifies the CRC of every table block this read loads, even when
    /// [`Options::verify_checksums`] is off. A block already in the block cache is served
    /// without being verified again, as in LevelDB, so a block cached by an earlier unverified
    /// read is not checked. Defaults to `false`, as in LevelDB.
    pub verify_checksums: bool,
    /// Keeps the table blocks this read loads in the block cache. Defaults to `true`, as in
    /// LevelDB; turn it off for bulk scans so they do not push out the blocks other reads use.
    pub fill_cache: bool,
}

impl Default for ReadOptions {
    fn default() -> ReadOptions {
        ReadOptions {
            wait_for_pending_writes: false,
            verify_checksums: false,
            fill_cache: true,
        }
    }
}

impl ReadOptions {
    /// Sets [`wait_for_pending_writes`](ReadOptions::wait_for_pending_writes).
    #[must_use]
    pub fn wait_for_pending_writes(mut self, wait: bool) -> ReadOptions {
        self.wait_for_pending_writes = wait;
        self
    }

    /// Sets [`verify_checksums`](ReadOptions::verify_checksums).
    #[must_use]
    pub fn verify_checksums(mut self, verify: bool) -> ReadOptions {
        self.verify_checksums = verify;
        self
    }

    /// Sets [`fill_cache`](ReadOptions::fill_cache).
    #[must_use]
    pub fn fill_cache(mut self, fill: bool) -> ReadOptions {
        self.fill_cache = fill;
        self
    }
}

/// Options for a single write: [`Request::Write`](crate::engine::Request::Write).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct WriteOptions {
    /// Makes the write reach stable storage before it is answered. Defaults to `false`, as in
    /// LevelDB: the write survives a crash of the process but not of the machine. It has no
    /// effect with [`Durability::None`].
    pub sync: bool,
}

impl WriteOptions {
    /// Options for a write that is on stable storage when it is answered.
    #[must_use]
    pub fn synced() -> WriteOptions {
        WriteOptions { sync: true }
    }

    /// Sets [`sync`](WriteOptions::sync).
    #[must_use]
    pub fn sync(mut self, sync: bool) -> WriteOptions {
        self.sync = sync;
        self
    }
}

#[derive(Clone)]
pub(crate) struct CompressorList {
    compressors: [Option<Arc<dyn Compressor>>; 256],
    weights: [Option<usize>; 256],
    max_block_size: usize,
}

impl CompressorList {
    pub(crate) fn new() -> Self {
        const INIT: Option<Arc<dyn Compressor>> = None;
        Self {
            compressors: [INIT; 256],
            weights: [None; 256],
            max_block_size: compressor::DEFAULT_MAX_BLOCK_SIZE,
        }
    }

    pub(crate) fn set(
        &mut self,
        compressor: impl Compressor + 'static,
    ) -> Option<Arc<dyn Compressor>> {
        self.compressors
            .get_mut(usize::from(compressor.id().get()))
            .and_then(|slot| slot.replace(Arc::new(compressor)))
    }

    pub(crate) fn set_weight(&mut self, id: NonZeroU8, weight: usize) {
        if let Some(slot) = self.weights.get_mut(usize::from(id.get())) {
            *slot = Some(weight);
        }
    }

    pub(crate) fn decode_weight(&self, id: u8) -> usize {
        self.weights
            .get(usize::from(id))
            .copied()
            .flatten()
            .or_else(|| self.get(id).ok().map(Compressor::decode_weight))
            .unwrap_or(compressor::DEFAULT_DECODE_WEIGHT)
    }

    pub(crate) fn max_block_size(&self) -> usize {
        self.max_block_size
    }

    pub(crate) fn contains(&self, id: NonZeroU8) -> bool {
        self.compressors
            .get(usize::from(id.get()))
            .is_some_and(Option::is_some)
    }

    pub(crate) fn get(&self, id: u8) -> Result<&dyn Compressor> {
        self.compressors
            .get(usize::from(id))
            .and_then(Option::as_deref)
            .ok_or_else(|| {
                Error::new(
                    ErrorKind::NotSupported,
                    &format!("invalid compression id `{id}`"),
                )
            })
    }
}

impl Default for CompressorList {
    fn default() -> Self {
        let mut list = Self::new();
        list.set(compressor::SnappyCompressor);
        list
    }
}

impl fmt::Debug for CompressorList {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CompressorList")
            .field(
                &(1..=u8::MAX)
                    .filter_map(NonZeroU8::new)
                    .filter(|&id| self.contains(id))
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

pub(crate) fn database_span(options: &Options) -> tracing::Span {
    tracing::info_span!(target: "leveldb", "leveldb", db = options.label.as_deref().unwrap_or("db"))
}

#[cfg(test)]
pub fn for_test() -> Options {
    Options::default()
        .no_compression()
        .bloom_filter(10)
        .verify_checksums(true)
}

pub(crate) const NUM_NON_TABLE_CACHE_FILES: usize = 10;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_defaults_and_debug() {
        let opt = Options::default();
        let debug = format!("{opt:?}");
        assert!(
            debug.starts_with("Options { cmp: \"leveldb.BytewiseComparator\""),
            "{debug}"
        );
        assert!(
            debug.contains("compressor_list: CompressorList([1"),
            "{debug}"
        );
    }

    #[test]
    fn test_level_tuning_defaults_match_leveldb() {
        let opt = Options::default().sanitized().unwrap();
        assert_eq!(opt.l0_compaction_trigger, 4);
        assert_eq!(opt.l0_slowdown_writes_trigger, 8);
        assert_eq!(opt.l0_stop_writes_trigger, 12);
        assert_eq!(opt.level_base_bytes, 10 << 20);
        assert_eq!(opt.level_size_multiplier, 10);
    }

    #[test]
    fn test_invalid_level_tuning_is_rejected() {
        let invalid = [
            Options::default().l0_compaction_trigger(0),
            Options::default().l0_compaction_trigger(9),
            Options::default().l0_stop_writes_trigger(7),
            Options::default().level_base_bytes(0),
            Options::default().level_size_multiplier(1),
        ];
        for opt in invalid {
            let error = opt.sanitized().unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidArgument);
        }
        let valid = Options::default()
            .l0_compaction_trigger(2)
            .l0_slowdown_writes_trigger(2)
            .l0_stop_writes_trigger(2)
            .level_size_multiplier(2);
        assert!(valid.sanitized().is_ok());
    }

    struct Id9;

    impl Compressor for Id9 {
        fn id(&self) -> NonZeroU8 {
            NonZeroU8::new(9).unwrap()
        }

        fn encode(&self, block: &[u8]) -> Result<Vec<u8>> {
            Ok(block.to_vec())
        }

        fn decode(&self, block: &[u8], _limit: usize) -> Result<Vec<u8>> {
            Ok(block.to_vec())
        }
    }

    #[test]
    fn test_register_and_select_compressor() {
        let id = NonZeroU8::new(9).unwrap();
        let registered = Options::default().register_compressor(Id9);
        assert!(registered.compressor_list.contains(id));
        assert_eq!(
            registered.compressor,
            Some(compressor::SnappyCompressor::ID)
        );

        let selected = Options::default().compressor(Id9);
        assert!(selected.compressor_list.contains(id));
        assert_eq!(selected.compressor, Some(id));
        assert_eq!(selected.no_compression().compressor, None);
    }

    #[test]
    fn test_decode_weight_defaults_and_overrides() {
        let id = NonZeroU8::new(9).unwrap();
        let snappy = compressor::SnappyCompressor::ID;
        let options = Options::default().register_compressor(Id9);
        assert_eq!(options.compressor_list.decode_weight(snappy.get()), 1);
        assert_eq!(options.compressor_list.decode_weight(id.get()), 8);
        assert_eq!(options.compressor_list.decode_weight(77), 8);
        let tuned = options.decode_weight(id, 2).decode_weight(snappy, 5);
        assert_eq!(tuned.compressor_list.decode_weight(id.get()), 2);
        assert_eq!(tuned.compressor_list.decode_weight(snappy.get()), 5);
        let late = Options::default()
            .decode_weight(id, 3)
            .register_compressor(Id9);
        assert_eq!(late.compressor_list.decode_weight(id.get()), 3);
    }
}
