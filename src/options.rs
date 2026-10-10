use crate::Result;
use crate::db::infolog::Logger;
use crate::env::Env;
use crate::env::mem_env::MemEnv;
use crate::table::filter;
use crate::util::cmp::{Cmp, DefaultCmp};
use crate::util::compressor::{self, Compressor, CompressorId, NO_COMPRESSION};
use crate::{Status, StatusCode};

use std::default::Default;
use std::fmt;
use std::num::NonZeroU8;
use std::ops::Deref;
use std::sync::Arc;

const KB: usize = 1 << 10;
const MB: usize = KB * KB;

const BLOCK_MAX_SIZE: usize = 4 * KB;
/// Default byte budget for the block cache (`Options::block_cache_capacity_bytes`). This is the
/// single source of truth for the default block cache capacity, matching canonical LevelDB's
/// 8 MiB default.
const BLOCK_CACHE_CAPACITY: usize = 8 * MB;
const WRITE_BUFFER_SIZE: usize = 4 * MB;
const DEFAULT_BITS_PER_KEY: u32 = 10; // NOTE: This may need to be optimized.

/// Controls how and where compaction work is performed. This is a deliberate, documented
/// extension over upstream LevelDB, which always schedules compaction on a background thread
/// via the `Env`. Most users should keep the default (`Background`); the other modes exist for
/// deterministic / single-threaded or fully user-driven operation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CompactionMode {
    /// Default. `DB::open` spawns a dedicated background compaction thread (joined on `Drop`).
    /// Automatic memtable flushes and level compactions run on that thread, overlapping
    /// foreground reads and writes: a write only pauses when it hits the L0 slowdown/stop
    /// backpressure and must wait for the background thread to catch up. This is the only mode
    /// that matches upstream LevelDB.
    #[default]
    Background,

    /// No background thread is spawned. All automatic compaction work — memtable flushes AND
    /// level compactions — runs *synchronously on the calling thread*, inside the write path
    /// (`make_room_for_write`). This is deterministic and single-threaded-friendly: nothing
    /// compacts unless a foreground call drives it. The trade-off is that a write may pause while it runs
    /// the compaction its own memtable rotation triggered. L0 backpressure (slowdown/stop) is
    /// still honored, but instead of *waiting* for a background thread the write *does the work*
    /// to bring L0 back under the stop trigger. `compact_range` / `flush` / `maybe_compact` also
    /// run their work inline on the caller.
    Inline,

    /// No background thread is spawned and NO automatic level compaction is ever performed. The
    /// user is fully in control: call [`DB::compact_range`], [`DB::maybe_compact`] and/or
    /// [`DB::compact_step`] to drive compaction. Memtable flushes still happen inline when the
    /// write path *must* rotate the memtable (otherwise, once the memtable filled, writes could
    /// never proceed) — this is the one piece of compaction that Manual mode cannot avoid.
    ///
    /// IMPORTANT: the L0 slowdown/stop write throttles are DISABLED in this mode. L0 files grow
    /// **unbounded** until the user compacts. Reads remain correct at all times, but get slower as
    /// L0 accumulates (every L0 file may have to be consulted). It is the user's responsibility to
    /// compact periodically to keep L0 in check; [`DB::get_property`] with
    /// `"leveldb.num-files-at-level0"` reports how many files it holds.
    ///
    /// [`DB::compact_range`]: crate::DB::compact_range
    /// [`DB::maybe_compact`]: crate::DB::maybe_compact
    /// [`DB::compact_step`]: crate::DB::compact_step
    /// [`DB::get_property`]: crate::DB::get_property
    Manual,
}

/// Options contains general parameters for a LevelDB instance. Most of the names are
/// self-explanatory; the defaults are defined in the `Default` implementation.
// The flags mirror LevelDB's options one to one, and the fields are public: turning them into
// enums or a bitflags type would break every user that sets them.
#[allow(clippy::struct_excessive_bools)]
#[derive(Clone)]
pub struct Options {
    pub cmp: Arc<dyn Cmp + Send + Sync>,
    pub env: Arc<dyn Env + Send + Sync>,
    /// Where the database writes its informational log. `None` (the default) logs to a `LOG` file
    /// in the database directory.
    pub log: Option<Logger>,
    pub create_if_missing: bool,
    pub error_if_exists: bool,
    pub paranoid_checks: bool,
    /// If true, the CRC of every block read from a table is verified before the block is used.
    ///
    /// NOTE on default semantics: in canonical LevelDB this flag lives on a separate
    /// `ReadOptions` and defaults to `false`, with `paranoid_checks` driving checksum
    /// verification at open/compaction time instead. rusty-leveldb has a single combined
    /// `Options` struct with no separate `ReadOptions`, so this field defaults to `true` here:
    /// every block read is verified unless the caller opts out by setting it to `false`.
    pub verify_checksums: bool,
    pub write_buffer_size: usize,
    /// Clipped to `[74, 50000]` when the database is opened, as in LevelDB.
    ///
    /// Defaults to 1024, whereas LevelDB defaults to 1000. The default is kept for existing users;
    /// set 1000 to match LevelDB.
    pub max_open_files: usize,
    pub max_file_size: usize,
    /// Byte budget of the block cache; 0 disables block caching.
    pub block_cache_capacity_bytes: usize,
    pub block_size: usize,
    /// 0 is treated as 1.
    pub block_restart_interval: usize,
    /// Id in `compressor_list` of the compressor used for newly written table blocks, or `None` to
    /// store them uncompressed. Blocks are read with whichever compressor their stored id names,
    /// regardless of this setting. [`DB::open`](crate::DB::open) rejects an id that
    /// `compressor_list` does not contain.
    ///
    /// Defaults to `None`, whereas LevelDB compresses with Snappy by default. The default is kept
    /// for existing users; use [`Options::with_compressor`] with
    /// [`compressor::SnappyCompressor`] to match LevelDB.
    pub compressor: Option<NonZeroU8>,

    pub compressor_list: Arc<CompressorList>,
    pub reuse_logs: bool,
    pub reuse_manifest: bool,
    /// Builds a filter block for each table so reads can skip data blocks that cannot hold a key.
    /// `None` writes tables without one and ignores the filter blocks of existing tables, as a
    /// null `filter_policy` does in LevelDB. Defaults to a [`filter::BloomPolicy`] with 10 bits
    /// per key.
    pub filter_policy: Option<filter::SharedFilterPolicy>,
    /// How compaction is scheduled and run. Defaults to [`CompactionMode::Background`] (a
    /// dedicated compaction thread). See [`CompactionMode`] for the deterministic (`Inline`) and
    /// user-driven (`Manual`) alternatives.
    pub compaction_mode: CompactionMode,
}

#[cfg(feature = "fs")]
type DefaultEnv = crate::env::disk_env::PosixDiskEnv;

#[cfg(not(feature = "fs"))]
type DefaultEnv = crate::env::mem_env::MemEnv;

impl Default for Options {
    fn default() -> Options {
        Options {
            cmp: Arc::new(DefaultCmp),
            env: Arc::new(DefaultEnv::new()),
            log: None,
            create_if_missing: true,
            error_if_exists: false,
            paranoid_checks: false,
            // Defaults to true (see the field docs on `Options::verify_checksums`): a deliberate
            // divergence from canonical LevelDB's `ReadOptions` default of `false`, so the DB is
            // not made less safe by default.
            verify_checksums: true,
            write_buffer_size: WRITE_BUFFER_SIZE,
            max_open_files: 1 << 10,
            max_file_size: 2 << 20,
            block_cache_capacity_bytes: BLOCK_CACHE_CAPACITY,
            block_size: BLOCK_MAX_SIZE,
            block_restart_interval: 16,
            reuse_logs: false,
            reuse_manifest: false,
            compressor: None,
            compressor_list: Arc::new(CompressorList::default()),
            filter_policy: Some(Arc::new(filter::BloomPolicy::new(DEFAULT_BITS_PER_KEY))),
            compaction_mode: CompactionMode::Background,
        }
    }
}

impl Options {
    /// Returns options that make a database exist purely in memory instead of being stored on
    /// disk, with every other option at its default. This is useful for testing or ephemeral
    /// databases. Each call returns a separate in-memory file system.
    #[must_use]
    pub fn in_memory() -> Options {
        Options {
            env: Arc::new(MemEnv::new()),
            ..Options::default()
        }
    }

    /// Writes new table blocks with compressor `C`, registering `C::default()` under `C::ID` unless
    /// `compressor_list` already holds a compressor with that id.
    ///
    /// ```
    /// # use rusty_leveldb::{compressor::SnappyCompressor, CompressorId, Options};
    /// let opt = Options::default().with_compressor::<SnappyCompressor>();
    /// assert_eq!(opt.compressor, Some(SnappyCompressor::ID));
    /// ```
    #[must_use]
    pub fn with_compressor<C>(mut self) -> Options
    where
        C: Compressor + CompressorId + Default + 'static,
    {
        if !self.compressor_list.contains(C::ID) {
            Arc::make_mut(&mut self.compressor_list).set(C::default());
        }
        self.compressor = Some(C::ID);
        self
    }
}

// `env` is omitted: `Env` has no way to describe itself.
impl fmt::Debug for Options {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Options")
            .field("cmp", &self.cmp.id())
            .field("log", &self.log)
            .field("create_if_missing", &self.create_if_missing)
            .field("error_if_exists", &self.error_if_exists)
            .field("paranoid_checks", &self.paranoid_checks)
            .field("verify_checksums", &self.verify_checksums)
            .field("write_buffer_size", &self.write_buffer_size)
            .field("max_open_files", &self.max_open_files)
            .field("max_file_size", &self.max_file_size)
            .field(
                "block_cache_capacity_bytes",
                &self.block_cache_capacity_bytes,
            )
            .field("block_size", &self.block_size)
            .field("block_restart_interval", &self.block_restart_interval)
            .field("compressor", &self.compressor)
            .field("compressor_list", &self.compressor_list)
            .field("reuse_logs", &self.reuse_logs)
            .field("reuse_manifest", &self.reuse_manifest)
            .field(
                "filter_policy",
                &self.filter_policy.as_ref().map(|policy| policy.name()),
            )
            .field("compaction_mode", &self.compaction_mode)
            .finish_non_exhaustive()
    }
}

/// The compressors a database can read and write table blocks with, by on-disk id.
///
/// Id 0 marks uncompressed blocks: it is part of the table format, always resolves to
/// [`compressor::NoneCompressor`] and cannot be registered.
///
/// `Default` registers [`compressor::SnappyCompressor`] (id 1) and, with the `zstd` feature,
/// `compressor::ZstdCompressor` (id 2), like the code below
/// ```
/// # use rusty_leveldb::{compressor, CompressorList};
/// let mut list = CompressorList::new();
/// list.set(compressor::SnappyCompressor);
/// # #[cfg(feature = "zstd")]
/// list.set(compressor::ZstdCompressor);
/// ```
#[derive(Clone)]
pub struct CompressorList([Option<Arc<dyn Compressor>>; 256]);

impl CompressorList {
    /// Creates an empty list, in which only id 0 (uncompressed) resolves.
    #[must_use]
    pub fn new() -> Self {
        const INIT: Option<Arc<dyn Compressor>> = None;
        Self([INIT; 256])
    }

    /// Registers `compressor` under its [`CompressorId::ID`], returning the compressor previously
    /// registered there, if any.
    pub fn set<T>(&mut self, compressor: T) -> Option<Arc<dyn Compressor>>
    where
        T: Compressor + CompressorId + 'static,
    {
        self.set_with_id(T::ID, compressor)
    }

    /// Registers `compressor` under `id`, returning the compressor previously registered there, if
    /// any. Blocks already stored with `id` are then decoded by `compressor`.
    pub fn set_with_id(
        &mut self,
        id: NonZeroU8,
        compressor: impl Compressor + 'static,
    ) -> Option<Arc<dyn Compressor>> {
        self.0[id.get() as usize].replace(Arc::new(compressor))
    }

    /// Whether a compressor is registered under `id`.
    #[must_use]
    pub fn contains(&self, id: NonZeroU8) -> bool {
        self.0[id.get() as usize].is_some()
    }

    /// Returns the compressor for the compression type `id` stored with a block. Id 0 always
    /// resolves to [`compressor::NoneCompressor`]: as in LevelDB, it marks uncompressed blocks,
    /// which every table may contain (its filter block and any block that doesn't compress well).
    ///
    /// # Errors
    ///
    /// Returns a `NotSupported` error if no compressor is registered under a nonzero `id`.
    pub fn get(&self, id: u8) -> Result<&dyn Compressor> {
        if id == NO_COMPRESSION {
            return Ok(&compressor::NoneCompressor);
        }
        self.0[id as usize].as_deref().ok_or_else(|| {
            Status::new(
                StatusCode::NotSupported,
                &format!("invalid compression id `{id}`"),
            )
        })
    }
}

impl Default for CompressorList {
    fn default() -> Self {
        let mut list = Self::new();
        list.set(compressor::SnappyCompressor);
        #[cfg(feature = "zstd")]
        list.set(compressor::ZstdCompressor);
        list
    }
}

/// Lists the ids that have a compressor registered.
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

/// Same as [`Options::in_memory`].
#[must_use]
pub fn in_memory() -> Options {
    Options::in_memory()
}

#[cfg(test)]
pub fn for_test() -> Options {
    Options {
        env: Arc::new(MemEnv::new()),
        log: Some(crate::infolog::stderr()),
        ..Options::default()
    }
}

/// Files the DB keeps open outside the table cache (log, manifest, lock, info log, ...). The table
/// cache gets the rest of `max_open_files`.
pub(crate) const NUM_NON_TABLE_CACHE_FILES: usize = 10;

/// Options that [`sanitize_options`] has accepted and clipped. The database's components take
/// only these. Clones share the options.
#[derive(Clone, Debug)]
pub(crate) struct SanitizedOptions(Arc<Options>);

impl SanitizedOptions {
    /// The same options, logging to `log`.
    pub(crate) fn with_log(self, log: Logger) -> SanitizedOptions {
        let mut opt = Arc::unwrap_or_clone(self.0);
        opt.log = Some(log);
        SanitizedOptions(Arc::new(opt))
    }
}

impl Deref for SanitizedOptions {
    type Target = Options;

    fn deref(&self) -> &Options {
        &self.0
    }
}

/// Unwraps `sanitize_options(opt.clone())`; for tests.
#[cfg(test)]
pub(crate) fn sanitized(opt: &Options) -> SanitizedOptions {
    sanitize_options(opt.clone()).unwrap()
}

/// Rejects options that cannot work, so the failure surfaces up front instead of on a later
/// flush, and clips options that would otherwise break the DB, like LevelDB's `SanitizeOptions`.
/// Unlike LevelDB, the size options (`write_buffer_size`, `max_file_size`, `block_size`) are left
/// untouched: small values work (tests rely on them), and tuning them is the caller's business.
pub(crate) fn sanitize_options(mut opt: Options) -> Result<SanitizedOptions> {
    if let Some(id) = opt
        .compressor
        .filter(|&id| !opt.compressor_list.contains(id))
    {
        return Err(Status::new(
            StatusCode::InvalidArgument,
            &format!("compressor id {id} is not registered in compressor_list"),
        ));
    }
    opt.max_open_files = opt
        .max_open_files
        .clamp(64 + NUM_NON_TABLE_CACHE_FILES, 50_000);
    // LevelDB requires an interval >= 1; 0 is raised rather than rejected.
    opt.block_restart_interval = opt.block_restart_interval.max(1);
    Ok(SanitizedOptions(Arc::new(opt)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_defaults_and_debug() {
        assert_eq!(CompactionMode::default(), CompactionMode::Background);
        assert_eq!(
            Options::default().compaction_mode,
            CompactionMode::default()
        );

        let opt = Options::in_memory();
        let debug = format!("{opt:?}");
        assert!(
            debug.starts_with("Options { cmp: \"leveldb.BytewiseComparator\""),
            "{debug}"
        );
        assert!(
            debug.contains("compressor_list: CompressorList([1"),
            "{debug}"
        );
        assert!(debug.contains("compaction_mode: Background"), "{debug}");

        let db = crate::DB::open("debug", opt).unwrap();
        assert!(format!("{db:?}").starts_with("DB { path: \"debug\""));
        let snapshot = db.get_snapshot();
        assert_eq!(format!("{snapshot:?}"), "Snapshot { sequence: 0 }");
        let iter = db.new_iter().unwrap();
        assert!(format!("{iter:?}").starts_with("DBIterator { snapshot: Snapshot"));
    }
}
