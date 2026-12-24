use crate::Result;
use crate::table::filter::{self, BloomPolicy, FilterPolicy};
use crate::table::table_options::TableOptions;
use crate::util::cmp::{Comparator, KeyOrder};
use crate::util::compressor::{self, Compressor};
use crate::versions::level_options::LevelOptions;
use crate::{Error, ErrorKind};

use std::default::Default;
use std::fmt;
use std::num::NonZeroU8;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const KB: usize = 1 << 10;
const MB: usize = KB * KB;

const BLOCK_MAX_SIZE: usize = 4 * KB;
const BLOCK_CACHE_CAPACITY: usize = 8 * MB;
const INLINE_DECODE_LIMIT: usize = 8 * KB;
const WRITE_BUFFER_SIZE: usize = 4 * MB;

/// Whether the database syncs its files to disk. See [`Options::durability`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Durability {
    /// Tables, the MANIFEST and `CURRENT` are synced before use, and the write-ahead log is synced
    /// for writes that ask for it. This covers the files written by this session only.
    #[default]
    Full,
    /// Never syncs, and ignores the `sync` flag of writes. Data survives a process crash but not
    /// an operating system crash or power loss. After one, recent writes can be lost and the
    /// database may need `repair`.
    ///
    /// This outlives the session. A later one with [`Durability::Full`] does not sync the tables
    /// this one left behind, so first sync the files of the directory or compact the whole
    /// database.
    None,
}

/// General parameters for a database. Start from `Options::default()` and chain the setters.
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
    pub(crate) cmp: KeyOrder,
    pub(crate) label: Option<Arc<str>>,
    pub(crate) instance_tag: u64,
    pub(crate) create_if_missing: bool,
    pub(crate) error_if_exists: bool,
    pub(crate) paranoid_checks: bool,
    pub(crate) verify_checksums: bool,
    pub(crate) verify_compactions: bool,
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
    pub(crate) write_compressor: Option<Arc<dyn Compressor>>,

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

impl Options {
    pub(crate) fn table_options(&self) -> TableOptions {
        TableOptions {
            cmp: self.cmp.clone(),
            filter_policy: self.filter_policy.clone(),
            compressors: self.compressor_list.clone(),
            write_compressor: self.write_compressor.clone(),
            block_size: self.block_size,
            restart_interval: self.block_restart_interval,
            inline_decode_limit: self.inline_decode_limit,
            verify_checksums: self.verify_checksums,
            verify_index: self.verify_checksums || self.paranoid_checks,
        }
    }

    pub(crate) fn internal_table_options(&self) -> Arc<TableOptions> {
        Arc::new(self.table_options().internal())
    }

    pub(crate) fn level_options(&self) -> LevelOptions {
        LevelOptions {
            cmp: self.cmp.clone(),
            max_file_size: self.max_file_size,
            l0_compaction_trigger: self.l0_compaction_trigger,
            level_base_bytes: self.level_base_bytes,
            level_size_multiplier: self.level_size_multiplier,
        }
    }
}

impl Default for Options {
    fn default() -> Options {
        Options {
            cmp: KeyOrder::Bytewise,
            label: None,
            instance_tag: 0,
            create_if_missing: false,
            error_if_exists: false,
            paranoid_checks: false,
            verify_checksums: false,
            verify_compactions: true,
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
            write_compressor: Some(Arc::new(compressor::SnappyCompressor)),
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
    /// comparator it was created with. One with another name fails the open with
    /// [`ErrorKind::ComparatorMismatch`].
    #[must_use]
    pub fn comparator(mut self, comparator: impl Comparator + 'static) -> Options {
        self.cmp = KeyOrder::new(comparator);
        self
    }

    /// Creates the database if it does not exist. Defaults to `false`, so opening a missing
    /// database fails.
    ///
    /// A database exists when its directory has a `CURRENT` file. Creating one replays any
    /// write-ahead logs in the directory and deletes tables and MANIFESTs that have no `CURRENT`.
    /// To recover a database that lost its `CURRENT`, repair it instead, or its tables are lost.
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

    /// Fails on corruption found while replaying the log at open or reading tables during
    /// compaction, instead of skipping it. Also verifies the CRC of the index block of every
    /// table opened, so a damaged index is an error rather than missing keys. Blocks that reads
    /// load are covered by [`verify_checksums`](Options::verify_checksums). Defaults to `false`.
    ///
    /// A log or MANIFEST whose end is zeroed or cut off looks the same as after a crash in the
    /// middle of a write, so the open succeeds without the records from there on.
    #[must_use]
    pub fn paranoid_checks(mut self, paranoid_checks: bool) -> Options {
        self.paranoid_checks = paranoid_checks;
        self
    }

    /// Verifies the CRC of every index and data block read from a table. Filter blocks are
    /// always verified, and a damaged one is ignored. Defaults to `false`.
    #[must_use]
    pub fn verify_checksums(mut self, verify_checksums: bool) -> Options {
        self.verify_checksums = verify_checksums;
        self
    }

    /// Verifies the CRC of every block a compaction reads. Defaults to `true`.
    ///
    /// A damaged block then fails the compaction, and the database refuses writes until it is
    /// repaired. If this is off, writes go on, but the compaction can copy the damaged data into a
    /// new table with a valid CRC, after which nothing can detect it. Compactions also verify
    /// if [`verify_checksums`](Options::verify_checksums) or
    /// [`paranoid_checks`](Options::paranoid_checks) is on.
    #[must_use]
    pub fn verify_compactions(mut self, verify_compactions: bool) -> Options {
        self.verify_compactions = verify_compactions;
        self
    }

    pub(crate) fn compactions_verify(&self) -> bool {
        self.verify_compactions || self.verify_checksums || self.paranoid_checks
    }

    /// Sets how many bytes the memtable holds before it is flushed to a table. Clamped to 512
    /// bytes through 1 GiB.
    #[must_use]
    pub fn write_buffer_size(mut self, write_buffer_size: usize) -> Options {
        self.write_buffer_size = write_buffer_size;
        self
    }

    /// Sets the open file budget. Clamped to 74 through 50000 when the database is opened.
    #[must_use]
    pub fn max_open_files(mut self, max_open_files: usize) -> Options {
        self.max_open_files = max_open_files;
        self
    }

    /// Sets the size in bytes at which compaction starts a new table. Clamped to 512 bytes
    /// through 1 GiB.
    #[must_use]
    pub fn max_file_size(mut self, max_file_size: usize) -> Options {
        self.max_file_size = max_file_size;
        self
    }

    /// Sets the byte budget of the block cache. 0 disables it.
    #[must_use]
    pub fn block_cache_capacity(mut self, block_cache_capacity: usize) -> Options {
        self.block_cache_capacity = block_cache_capacity;
        self
    }

    /// Sets the uncompressed size in bytes at which a table closes a data block. Clamped to 64
    /// bytes through 4 MiB.
    #[must_use]
    pub fn block_size(mut self, block_size: usize) -> Options {
        self.block_size = block_size;
        self
    }

    /// Sets the stored block size up to which a block is decoded inline instead of as a
    /// [`Job`](crate::engine::Job). Defaults to 8 KiB.
    ///
    /// A compressed block counts as its stored size times the
    /// [decode weight](Compressor::decode_weight) of its compressor. Change a weight with
    /// [`Options::decode_weight`].
    #[must_use]
    pub fn inline_decode_limit(mut self, inline_decode_limit: usize) -> Options {
        self.inline_decode_limit = inline_decode_limit;
        self
    }

    /// Overrides the [decode weight](Compressor::decode_weight) of the compressor registered
    /// under `id`, whether it is registered before or after this call.
    ///
    /// A block is decoded inline when its stored size times the weight is at most
    /// [`inline_decode_limit`](Options::inline_decode_limit). Uncompressed blocks weigh 1.
    #[must_use]
    pub fn decode_weight(mut self, id: NonZeroU8, weight: usize) -> Options {
        Arc::make_mut(&mut self.compressor_list).set_weight(id, weight);
        self
    }

    /// Splits each memtable flush into up to `parts` jobs over separate key ranges, so a host
    /// that runs jobs in parallel can build blocks concurrently. Defaults to 1. Clamped to 1
    /// through 16.
    #[must_use]
    pub fn flush_parts(mut self, parts: usize) -> Options {
        self.flush_parts = parts.clamp(1, 16);
        self
    }

    /// Splits each compaction into up to `parts` jobs over separate key ranges, so a host that
    /// runs jobs in parallel can merge concurrently. Each part has at least
    /// [`max_file_size`](Options::max_file_size) of input. Defaults to 1. Clamped to 1 through 16.
    #[must_use]
    pub fn compaction_parts(mut self, parts: usize) -> Options {
        self.compaction_parts = parts.clamp(1, 16);
        self
    }

    /// Sets the number of keys between restart points in a block. 0 is treated as 1.
    #[must_use]
    pub fn block_restart_interval(mut self, block_restart_interval: usize) -> Options {
        self.block_restart_interval = block_restart_interval;
        self
    }

    /// Appends to the last write-ahead log at open instead of starting a new one, if it replayed
    /// cleanly.
    ///
    /// Leave this off for the open that follows an I/O error. After a failed sync, the operating
    /// system can keep returning bytes that never reached the disk, so the log replays cleanly and
    /// synced writes appended to it can be lost at a power loss.
    ///
    /// The open starts a new log if this one cannot be opened for appending, for example because it
    /// is read-only.
    #[must_use]
    pub fn reuse_logs(mut self, reuse_logs: bool) -> Options {
        self.reuse_logs = reuse_logs;
        self
    }

    /// Appends to the existing MANIFEST at open instead of writing a new one, if it is smaller
    /// than `max_file_size`.
    ///
    /// Leave this off for the open that follows an I/O error, for the same reason as with
    /// [`reuse_logs`](Options::reuse_logs). The open writes a new MANIFEST if this one cannot be
    /// opened for appending.
    #[must_use]
    pub fn reuse_manifest(mut self, reuse_manifest: bool) -> Options {
        self.reuse_manifest = reuse_manifest;
        self
    }

    /// Sets whether files are synced. Defaults to [`Durability::Full`].
    #[must_use]
    pub fn durability(mut self, durability: Durability) -> Options {
        self.durability = durability;
        self
    }

    /// Syncs a table after every 256 KiB appended to it instead of once at the end.
    #[must_use]
    pub fn sync_each_chunk(mut self, sync_each_chunk: bool) -> Options {
        self.sync_each_chunk = sync_each_chunk;
        self
    }

    /// Sets how many bytes of writes may be queued. Past that, the engine fails a new write with
    /// [`ErrorKind::Busy`](crate::ErrorKind::Busy). A host can hold writes back instead with a
    /// [`WriteGate`](crate::engine::WriteGate) of this size; the tokio host does by default and the
    /// Bevy host with `set_queue_writes(true)`.
    #[must_use]
    pub fn max_queued_write_bytes(mut self, max_queued_write_bytes: usize) -> Options {
        self.max_queued_write_bytes = max_queued_write_bytes;
        self
    }

    /// Marks table reads [`IoClass::Inline`](crate::engine::IoClass::Inline), so a host runs them
    /// on the thread that drives the engine instead of on a pool. Defaults to `false`.
    ///
    /// This only helps when the operating system's page cache holds the database, or with
    /// memory-mapped tables. A read that goes to disk blocks every other request.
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

    /// Sets how long opening retries while the database lock is held. After that it fails with
    /// [`ErrorKind::Locked`](crate::ErrorKind::Locked).
    #[must_use]
    pub fn lock_retry(mut self, lock_retry: Duration) -> Options {
        self.lock_retry = lock_retry;
        self
    }

    /// Sets the number of level-0 files at which level 0 is compacted. Defaults to 4.
    #[must_use]
    pub fn l0_compaction_trigger(mut self, files: usize) -> Options {
        self.l0_compaction_trigger = files;
        self
    }

    /// Sets the number of level-0 files at which each write is delayed by 1 ms. Must be at least
    /// the compaction trigger. Defaults to 8.
    #[must_use]
    pub fn l0_slowdown_writes_trigger(mut self, files: usize) -> Options {
        self.l0_slowdown_writes_trigger = files;
        self
    }

    /// Sets the number of level-0 files at which writes stop until compaction reduces them. Must
    /// be at least the slowdown trigger. Defaults to 12.
    #[must_use]
    pub fn l0_stop_writes_trigger(mut self, files: usize) -> Options {
        self.l0_stop_writes_trigger = files;
        self
    }

    /// Sets the target size in bytes of level 1. Must be above 0. Defaults to 10 MiB.
    #[must_use]
    pub fn level_base_bytes(mut self, bytes: usize) -> Options {
        self.level_base_bytes = bytes;
        self
    }

    /// Sets how many times larger each level's target size is than the previous level's. Must be
    /// at least 2. Defaults to 10.
    #[must_use]
    pub fn level_size_multiplier(mut self, multiplier: usize) -> Options {
        self.level_size_multiplier = multiplier;
        self
    }

    /// Sets the filter policy used to build a filter block for each table. Reads use it to skip
    /// blocks that cannot hold a key. There is none by default.
    ///
    /// If the comparator treats different bytes as the same key, the filter must too, or reads miss
    /// entries.
    #[must_use]
    pub fn filter_policy(mut self, policy: impl FilterPolicy + 'static) -> Options {
        self.filter_policy = Some(Arc::new(policy));
        self
    }

    /// Uses a [`BloomPolicy`] with `bits_per_key` bits per key as the filter policy. 10 is a
    /// common choice, and more than 100 counts as 100.
    ///
    /// The filter compares bytes, so do not use it with a comparator that treats different bytes as
    /// the same key: reads would miss entries.
    #[must_use]
    pub fn bloom_filter(self, bits_per_key: u32) -> Options {
        self.filter_policy(BloomPolicy::new(bits_per_key))
    }

    /// Writes tables without a filter block and ignores the filter blocks of existing tables.
    #[must_use]
    pub fn no_filter(mut self) -> Options {
        self.filter_policy = None;
        self
    }

    /// Registers `compressor` for reading blocks stored under its id, without using it for
    /// writing. Replaces any compressor already registered under that id. Reading a block whose
    /// id has no compressor fails with [`ErrorKind::NotSupported`].
    #[must_use]
    pub fn register_compressor(mut self, compressor: impl Compressor + 'static) -> Options {
        Arc::make_mut(&mut self.compressor_list).set(compressor);
        self
    }

    /// Registers `compressor` and writes new table blocks with it. Reads still use the compressor
    /// named by each block's stored id.
    ///
    /// ```
    /// # use leveldb::{compressor::SnappyCompressor, Options};
    /// let options = Options::default().compressor(SnappyCompressor);
    /// ```
    #[must_use]
    pub fn compressor(mut self, compressor: impl Compressor + 'static) -> Options {
        let compressor: Arc<dyn Compressor> = Arc::new(compressor);
        Arc::make_mut(&mut self.compressor_list).set_shared(compressor.clone());
        self.write_compressor = Some(compressor);
        self
    }

    /// Sets the largest size in bytes a compressed block may decompress to. Reads reject larger
    /// blocks, and writes store them uncompressed. Defaults to
    /// [`DEFAULT_MAX_BLOCK_SIZE`](compressor::DEFAULT_MAX_BLOCK_SIZE). Raise it to read tables
    /// written with larger compressed blocks.
    #[must_use]
    pub fn max_block_size(mut self, bytes: usize) -> Options {
        Arc::make_mut(&mut self.compressor_list).max_block_size = bytes;
        self
    }

    /// Stores new table blocks uncompressed. Existing compressed blocks can still be read.
    #[must_use]
    pub fn no_compression(mut self) -> Options {
        self.write_compressor = None;
        self
    }

    /// Sets the `db` field of the `leveldb` tracing span. Hosts that open a path use the path
    /// unless a label is set.
    #[must_use]
    pub fn label(mut self, label: impl AsRef<str>) -> Options {
        self.label = Some(Arc::from(label.as_ref()));
        self
    }

    /// Sets the label unless one is already set.
    #[must_use]
    pub fn default_label(self, label: impl AsRef<str>) -> Options {
        if self.label.is_some() {
            return self;
        }
        self.label(label)
    }

    /// Tags the database so that a snapshot from another database is refused with
    /// `InvalidArgument`. When left at 0, [`Engine::open`](crate::engine::Engine::open) takes the
    /// next value of a process-wide counter, so databases opened in one process differ.
    #[must_use]
    pub fn instance_tag(mut self, tag: u64) -> Options {
        self.instance_tag = tag;
        self
    }

    pub(crate) fn tagged(mut self) -> Options {
        static NEXT_INSTANCE: AtomicU64 = AtomicU64::new(1);
        if self.instance_tag == 0 {
            self.instance_tag = NEXT_INSTANCE.fetch_add(1, Ordering::Relaxed);
        }
        self
    }

    pub(crate) fn sanitized(self) -> Result<Options> {
        let mut opt = self;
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
            .field("cmp", &self.cmp.name())
            .field("label", &self.label)
            .field("create_if_missing", &self.create_if_missing)
            .field("error_if_exists", &self.error_if_exists)
            .field("paranoid_checks", &self.paranoid_checks)
            .field("verify_checksums", &self.verify_checksums)
            .field("verify_compactions", &self.verify_compactions)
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
            .field(
                "write_compressor",
                &self.write_compressor.as_ref().map(Compressor::id),
            )
            .field("compressor_list", &self.compressor_list)
            .field(
                "filter_policy",
                &self.filter_policy.as_ref().map(FilterPolicy::name),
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
            .field("reuse_logs", &self.reuse_logs)
            .field("reuse_manifest", &self.reuse_manifest)
            .finish_non_exhaustive()
    }
}

/// Options for a single read: [`Request::Get`](crate::engine::Request::Get),
/// [`Request::GetSnapshot`](crate::engine::Request::GetSnapshot) and
/// [`Request::NewIterator`](crate::engine::Request::NewIterator).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReadOptions {
    /// Makes the read see every write submitted before it. Otherwise a read submitted right
    /// after a write may miss it. The read waits until queued and in-flight writes are applied.
    /// Defaults to `false`.
    pub wait_for_pending_writes: bool,
    /// Verifies the CRC of every table block this read loads, even when
    /// [`Options::verify_checksums`] is off. Blocks already in the block cache are not
    /// verified again. Defaults to `false`.
    pub verify_checksums: bool,
    /// Keeps the table blocks this read loads in the block cache. Defaults to `true`. Turn it
    /// off for bulk scans.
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
    /// Syncs the write to stable storage before it is answered. Defaults to `false`, so the
    /// write survives a process crash but not a machine crash. Has no effect with
    /// [`Durability::None`].
    pub sync: bool,
}

impl WriteOptions {
    /// Options for a write that is synced before it is answered.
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
        self.set_shared(Arc::new(compressor))
    }

    pub(crate) fn set_shared(
        &mut self,
        compressor: Arc<dyn Compressor>,
    ) -> Option<Arc<dyn Compressor>> {
        self.compressors
            .get_mut(usize::from(compressor.id().get()))
            .and_then(|slot| slot.replace(compressor))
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
                    format!(
                        "no compressor is registered for id {id}, add it with \
                         Options::register_compressor"
                    ),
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
mod tests;
