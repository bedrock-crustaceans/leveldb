use crate::cursor::Cursor;
use crate::entries::Entries;
use crate::inner::Inner;
use crate::pending::Pending;
use crate::reads::Reads;
use leveldb::cursor::Bounds;
use leveldb::engine::Request;
use leveldb::{ReadOptions, SequenceNumber};

use std::ops::RangeBounds;
use std::sync::Arc;

pub(crate) struct Lease {
    pub(crate) inner: Arc<Inner>,
    pub(crate) snapshot: leveldb::engine::Snapshot,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.inner.fire(Request::ReleaseSnapshot(self.snapshot));
    }
}

impl std::fmt::Debug for Lease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lease")
            .field("sequence", &self.snapshot.sequence())
            .finish_non_exhaustive()
    }
}

/// A view of the database as of the moment [`Db::snapshot`](crate::Db::snapshot) took it.
///
/// The snapshot is released when it and its clones are dropped. It keeps the database alive.
#[derive(Clone)]
pub struct Snapshot {
    lease: Arc<Lease>,
}

impl std::fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("sequence", &self.lease.snapshot.sequence())
            .finish_non_exhaustive()
    }
}

impl Snapshot {
    pub(crate) fn new(inner: Arc<Inner>, snapshot: leveldb::engine::Snapshot) -> Snapshot {
        Snapshot {
            lease: Arc::new(Lease { inner, snapshot }),
        }
    }

    /// The sequence number of the last write the snapshot sees.
    #[must_use]
    pub fn sequence(&self) -> SequenceNumber {
        self.lease.snapshot.sequence()
    }

    /// Reads the value of `key` as of the snapshot, which is `None` if it had none.
    ///
    /// # Errors
    ///
    /// Fails if a table the lookup needs cannot be read or is corrupt.
    pub fn get(&self, key: impl AsRef<[u8]>) -> Pending<Option<Vec<u8>>> {
        self.get_with(key, ReadOptions::default())
    }

    /// Like [`get`](Snapshot::get), with `options`.
    ///
    /// # Errors
    ///
    /// Fails as [`get`](Snapshot::get) does.
    pub fn get_with(
        &self,
        key: impl AsRef<[u8]>,
        options: ReadOptions,
    ) -> Pending<Option<Vec<u8>>> {
        self.reads().get(key, options)
    }

    /// Reads the values of `keys` as of the snapshot, as [`Db::get_many`](crate::Db::get_many) does.
    ///
    /// # Errors
    ///
    /// Fails with the first error of any lookup.
    pub fn get_many(
        &self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Pending<Vec<Option<Vec<u8>>>> {
        self.get_many_with(keys, ReadOptions::default())
    }

    /// Like [`get_many`](Snapshot::get_many), with `options`.
    ///
    /// # Errors
    ///
    /// Fails as [`get_many`](Snapshot::get_many) does.
    pub fn get_many_with(
        &self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        options: ReadOptions,
    ) -> Pending<Vec<Option<Vec<u8>>>> {
        self.reads().get_many(keys, options)
    }

    /// Streams every entry of the snapshot in key order.
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> Entries {
        self.entries(Bounds::all())
    }

    /// Streams the entries of the snapshot whose keys are in `range`; see [`Db::range`](crate::Db::range).
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Entries {
        self.entries(Bounds::range(range))
    }

    /// Streams the entries of the snapshot whose keys start with `prefix`.
    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> Entries {
        self.entries(Bounds::prefix(prefix))
    }

    fn entries(&self, bounds: Bounds) -> Entries {
        self.reads().entries(bounds)
    }

    fn reads(&self) -> Reads<'_> {
        Reads {
            inner: &self.lease.inner,
            lease: Some(&self.lease),
        }
    }

    /// Creates a seekable cursor over the snapshot; see [`Db::cursor`](crate::Db::cursor).
    ///
    /// # Errors
    ///
    /// Fails if the database is closed.
    pub fn cursor(&self) -> Pending<Cursor> {
        self.cursor_with(&Bounds::all(), ReadOptions::default())
    }

    /// Like [`cursor`](Snapshot::cursor), for a cursor that only yields the keys in `bounds`, read
    /// with `options`.
    ///
    /// # Errors
    ///
    /// Fails if the database is closed.
    pub fn cursor_with(&self, bounds: &Bounds, options: ReadOptions) -> Pending<Cursor> {
        self.reads().cursor(bounds, options)
    }
}
