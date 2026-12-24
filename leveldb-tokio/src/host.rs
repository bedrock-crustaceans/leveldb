use crate::db::Db;
use crate::files::Files;
use crate::inner::{Inner, Shared};
use crate::pool::IoPool;
use crate::task::{closed, spawn};
use leveldb::{Options, Result};

use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, Clone, Default)]
enum Io {
    #[default]
    Default,
    Threads(usize),
    Shared(Arc<IoPool>),
}

/// How the tokio host runs a database, as opposed to how the database behaves, which
/// [`Options`] decide.
///
/// ```no_run
/// # async fn run() -> leveldb_tokio::Result<()> {
/// use leveldb_tokio::{HostOptions, MemFiles, Options};
///
/// let options = Options::default().create_if_missing(true);
/// let db = HostOptions::new().io_threads(2).open(MemFiles::new(), options).await?;
/// # db.close().await
/// # }
/// ```
#[derive(Debug, Clone, Default)]
pub struct HostOptions {
    io: Io,
}

impl HostOptions {
    /// The defaults: a pool of [`IoPool::default_threads`] threads of the database's own.
    #[must_use]
    pub fn new() -> HostOptions {
        HostOptions::default()
    }

    /// Gives the database `threads` threads of its own for blocking file operations.
    #[must_use]
    pub fn io_threads(mut self, threads: usize) -> HostOptions {
        self.io = Io::Threads(threads);
        self
    }

    /// Runs file operations on `pool`, which several databases can share.
    #[must_use]
    pub fn io_pool(mut self, pool: Arc<IoPool>) -> HostOptions {
        self.io = Io::Shared(pool);
        self
    }

    /// Opens the database on `files`, such as [`MemFiles`](crate::MemFiles).
    ///
    /// Must be called within a tokio runtime that has time enabled.
    ///
    /// # Errors
    ///
    /// Fails as [`Db::open`] does, and if an IO thread cannot be started or the call is not within
    /// a tokio runtime.
    pub async fn open(self, files: impl Files, options: Options) -> Result<Db> {
        let pool = match self.io {
            Io::Default => Arc::new(IoPool::new(IoPool::default_threads())?),
            Io::Threads(threads) => Arc::new(IoPool::new(threads)?),
            Io::Shared(pool) => pool,
        };
        let (commands, received) = mpsc::unbounded_channel();
        let (opened, open_result) = oneshot::channel();
        let shared = Arc::new(Shared::default());
        spawn(files, options, received, opened, pool, shared.clone())?;
        let inner = Arc::new(Inner::new(commands, shared));
        open_result.await.map_err(|_| closed())??;
        Ok(Db::from_inner(inner))
    }
}
