use crate::util::cmp::{Cmp, DefaultCmp};
use crate::util::compressor::{self, Compressor, CompressorId};
use crate::env::Env;
use crate::db::infolog::{self, Logger};
use crate::env::mem_env::MemEnv;
use crate::util::types::{share, Shared};
use crate::Result;
use crate::table::filter;
use crate::{Status, StatusCode};

use std::default::Default;
use std::sync::Arc;

const KB: usize = 1 << 10;
const MB: usize = KB * KB;

const BLOCK_MAX_SIZE: usize = 4 * KB;
/// Default byte budget for the block cache (`Options::block_cache_capacity_bytes`). This is the
/// single source of truth for the default block cache capacity, matching C++ LevelDB's 8 MiB
/// default block cache.
const BLOCK_CACHE_CAPACITY: usize = 8 * MB;
const WRITE_BUFFER_SIZE: usize = 4 * MB;
const DEFAULT_BITS_PER_KEY: u32 = 10; // NOTE: This may need to be optimized.

/// Controls how and where compaction work is performed. This is a deliberate, documented
/// extension over upstream C++ LevelDB, which always schedules compaction on a background thread
/// via the `Env`. Most users should keep the default (`Background`); the other modes exist for
/// deterministic / single-threaded or fully user-driven operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionMode {
    /// Default, and byte-for-byte the historical behavior. `DB::open` spawns a dedicated
    /// background compaction thread (joined on `Drop`). Automatic memtable flushes and level
    /// compactions run on that thread, overlapping foreground reads and writes: a write only
    /// pauses when it hits the L0 slowdown/stop backpressure and must wait for the background
    /// thread to catch up. This is the only mode that matches upstream LevelDB.
    Background,

    /// No background thread is spawned. All automatic compaction work — memtable flushes AND
    /// level compactions — runs *synchronously on the calling thread*, inside the write path
    /// (`make_room_for_write`), exactly like rusty-leveldb behaved before the background thread
    /// was introduced. This is deterministic and single-threaded-friendly: nothing compacts
    /// unless a foreground call drives it. The trade-off is that a write may pause while it runs
    /// the compaction its own memtable rotation triggered. L0 backpressure (slowdown/stop) is
    /// still honored, but instead of *waiting* for a background thread the write *does the work*
    /// to bring L0 back under the stop trigger. `compact_range` / `flush` / `maybe_compact` also
    /// run their work inline on the caller.
    Inline,

    /// No background thread is spawned and NO automatic level compaction is ever performed. The
    /// user is fully in control: call [`DB::compact_range`] and/or [`DB::maybe_compact`] to drive
    /// compaction. Memtable flushes still happen inline when the write path *must* rotate the
    /// memtable (otherwise, once the memtable filled, writes could never proceed) — this is the
    /// one piece of compaction that Manual mode cannot avoid.
    ///
    /// IMPORTANT: the L0 slowdown/stop write throttles are DISABLED in this mode. L0 files grow
    /// **unbounded** until the user compacts. Reads remain correct at all times, but get slower as
    /// L0 accumulates (every L0 file may have to be consulted). It is the user's responsibility to
    /// call [`DB::maybe_compact`] (or [`DB::compact_range`]) periodically to keep L0 in check.
    Manual,
}

/// Options contains general parameters for a LevelDB instance. Most of the names are
/// self-explanatory; the defaults are defined in the `Default` implementation.
#[derive(Clone)]
pub struct Options {
    pub cmp: Arc<dyn Cmp + Send + Sync>,
    pub env: Arc<dyn Env + Send + Sync>,
    pub log: Option<Shared<Logger>>,
    pub create_if_missing: bool,
    pub error_if_exists: bool,
    pub paranoid_checks: bool,
    /// If true, the CRC of every block read from a table is verified before the block is used.
    ///
    /// NOTE on default semantics: In C++ LevelDB this flag lives on `ReadOptions` and defaults to
    /// `false`; checksum verification at open/compaction time is then driven by `paranoid_checks`
    /// (see table/table.cc and db/version_set.cc). rusty-leveldb has a single combined `Options`
    /// struct (no separate `ReadOptions`), and historically `read_table_block` ALWAYS verified the
    /// block CRC. To avoid silently weakening the database's default safety, this field defaults to
    /// `true` here, preserving the previous always-verify behavior. Set it to `false` to skip the
    /// per-block CRC check (matching C++ `ReadBlock` when `verify_checksums == false`).
    pub verify_checksums: bool,
    pub write_buffer_size: usize,
    pub max_open_files: usize,
    pub max_file_size: usize,
    pub block_cache_capacity_bytes: usize,
    pub block_size: usize,
    pub block_restart_interval: usize,
    /// Compressor id in CompressorList
    pub compressor: u8,

    pub compressor_list: Arc<CompressorList>,
    pub reuse_logs: bool,
    pub reuse_manifest: bool,
    pub filter_policy: filter::BoxedFilterPolicy,
    /// How compaction is scheduled and run. Defaults to [`CompactionMode::Background`] (a
    /// dedicated compaction thread), which is byte-for-byte the historical behavior. See
    /// [`CompactionMode`] for the deterministic (`Inline`) and user-driven (`Manual`) alternatives.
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
            // Defaults to true to preserve the pre-existing always-verify behavior; see the field
            // docs on `Options::verify_checksums`. This is a deliberate divergence from the C++
            // `ReadOptions` default (false) so that the DB is not made less safe by default.
            verify_checksums: true,
            write_buffer_size: WRITE_BUFFER_SIZE,
            max_open_files: 1 << 10,
            max_file_size: 2 << 20,
            block_cache_capacity_bytes: BLOCK_CACHE_CAPACITY,
            block_size: BLOCK_MAX_SIZE,
            block_restart_interval: 16,
            reuse_logs: false,
            reuse_manifest: false,
            compressor: 0,
            compressor_list: Arc::new(CompressorList::default()),
            filter_policy: Arc::new(filter::BloomPolicy::new(DEFAULT_BITS_PER_KEY)),
            // Default preserves the historical behavior exactly: a dedicated background thread.
            compaction_mode: CompactionMode::Background,
        }
    }
}

/// Customize compressor method for leveldb
///
/// `Default` value is like the code below
/// ```
/// # use rusty_leveldb::{compressor, CompressorList};
/// let mut list = CompressorList::new();
/// list.set(compressor::NoneCompressor);
/// list.set(compressor::SnappyCompressor);
/// ```
pub struct CompressorList([Option<Box<dyn Compressor + Send + Sync>>; 256]);

impl CompressorList {
    /// Create a **Empty** compressor list
    pub fn new() -> Self {
        const INIT: Option<Box<dyn Compressor + Send + Sync>> = None;
        Self([INIT; 256])
    }

    /// Set compressor with the id in `CompressorId` trait
    pub fn set<T>(&mut self, compressor: T)
    where
        T: Compressor + CompressorId + Send + Sync + 'static,
    {
        self.set_with_id(T::ID, compressor)
    }

    /// Set compressor with id
    pub fn set_with_id(&mut self, id: u8, compressor: impl Compressor + Send + Sync + 'static) {
        self.0[id as usize] = Some(Box::new(compressor));
    }

    pub fn is_set(&self, id: u8) -> bool {
        self.0[id as usize].is_some()
    }

    pub fn get(&self, id: u8) -> Result<&(dyn Compressor + Send + Sync)> {
        self.0[id as usize]
            .as_ref()
            .map(AsRef::as_ref)
            .ok_or_else(|| Status {
                code: StatusCode::NotSupported,
                err: format!("invalid compression id `{}`", id),
            })
    }
}

impl Default for CompressorList {
    fn default() -> Self {
        let mut list = Self::new();
        list.set(compressor::NoneCompressor);
        list.set(compressor::SnappyCompressor);
        #[cfg(feature = "zstd")]
        list.set(compressor::ZstdCompressor);
        list
    }
}

/// Returns Options that will cause a database to exist purely in-memory instead of being stored on
/// disk. This is useful for testing or ephemeral databases.
pub fn in_memory() -> Options {
    Options {
        env: Arc::new(MemEnv::new()),
        ..Options::default()
    }
}

pub fn for_test() -> Options {
    Options {
        env: Arc::new(MemEnv::new()),
        log: Some(share(infolog::stderr())),
        ..Options::default()
    }
}
