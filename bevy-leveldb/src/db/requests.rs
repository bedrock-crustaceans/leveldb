use super::LevelDb;
use crate::cursor::Cursor;
use crate::snapshot::{Snapshot, SnapshotView};
use crate::ticket::{Kind, Ticket};
use leveldb::cursor::Bounds;
use leveldb::engine::{FromResponse, Request};
use leveldb::{Property, ReadOptions, WriteBatch, WriteOptions};

use std::ops::{Range, RangeBounds};

impl LevelDb {
    /// Applies `batch` atomically.
    ///
    /// The ticket fails with the I/O error that stopped the write, after which the database refuses
    /// further writes.
    pub fn write(&mut self, batch: WriteBatch) -> Ticket<()> {
        self.write_with(batch, WriteOptions::default())
    }

    /// Like [`write`](LevelDb::write), with `options`: with `sync` the write is on stable storage
    /// when the ticket resolves.
    pub fn write_with(&mut self, batch: WriteBatch, options: WriteOptions) -> Ticket<()> {
        self.request(Request::write(batch, options))
    }

    /// Sets `key` to `value`.
    pub fn put(&mut self, key: impl AsRef<[u8]>, value: impl AsRef<[u8]>) -> Ticket<()> {
        self.put_with(key, value, WriteOptions::default())
    }

    /// Like [`put`](LevelDb::put), with `options`.
    pub fn put_with(
        &mut self,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]>,
        options: WriteOptions,
    ) -> Ticket<()> {
        self.request(Request::put(key, value, options))
    }

    /// Removes `key`.
    pub fn delete(&mut self, key: impl AsRef<[u8]>) -> Ticket<()> {
        self.delete_with(key, WriteOptions::default())
    }

    /// Like [`delete`](LevelDb::delete), with `options`.
    pub fn delete_with(&mut self, key: impl AsRef<[u8]>, options: WriteOptions) -> Ticket<()> {
        self.request(Request::delete(key, options))
    }

    /// Reads the value of `key`, which is `None` if it has none.
    ///
    /// The ticket fails if a table the lookup needs cannot be read or is corrupt.
    pub fn get(&mut self, key: impl AsRef<[u8]>) -> Ticket<Option<Vec<u8>>> {
        self.get_with(key, ReadOptions::default())
    }

    /// Like [`get`](LevelDb::get), with `options`.
    pub fn get_with(
        &mut self,
        key: impl AsRef<[u8]>,
        options: ReadOptions,
    ) -> Ticket<Option<Vec<u8>>> {
        self.request(Request::get(key, None, options))
    }

    /// Reads the values of `keys`, one lookup each. The ticket resolves to the values in the order of
    /// `keys`, or to the first error.
    pub fn get_many(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        self.get_many_with(keys, ReadOptions::default())
    }

    /// Like [`get_many`](LevelDb::get_many), with `options`.
    pub fn get_many_with(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        options: ReadOptions,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        self.get_many_at(keys, None, options)
    }

    pub(crate) fn get_many_at(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        snapshot: Option<leveldb::engine::Snapshot>,
        options: ReadOptions,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        let ops = Request::get_many(keys, snapshot, options, |request| self.track(request)).into();
        Ticket::new(
            Kind::Many(ops, <Vec<Option<Vec<u8>>> as FromResponse>::from_responses),
            &self.releases,
        )
    }

    /// Writes the memtable to a table; the ticket resolves when that is done.
    pub fn flush(&mut self) -> Ticket<()> {
        self.request(Request::Flush)
    }

    /// Compacts the entries whose keys are in `range` down to the deepest level they reach. An
    /// excluded bound is compacted too. The ticket resolves when done.
    pub fn compact_range<K: AsRef<[u8]>>(&mut self, range: impl RangeBounds<K>) -> Ticket<()> {
        self.request(Request::compact_range(range))
    }

    /// Like [`compact_range`](LevelDb::compact_range), for the whole database.
    pub fn compact_all(&mut self) -> Ticket<()> {
        self.request(Request::compact_all())
    }

    /// Reads the approximate number of bytes of file space the entries of each range use, such as
    /// `["a".."m", "m".."z"]`. Memtable contents are not counted. The ticket fails with
    /// [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument) for more than 1024 ranges.
    pub fn approximate_sizes<K: AsRef<[u8]>>(
        &mut self,
        ranges: impl IntoIterator<Item = Range<K>>,
    ) -> Ticket<Vec<u64>> {
        self.request(Request::approximate_sizes(ranges))
    }

    /// Resolves when no flush or compaction is running or due.
    pub fn wait_idle(&mut self) -> Ticket<()> {
        self.request(Request::WaitIdle)
    }

    /// Reads `property`, which is `None` if the database has no such property, for instance a level
    /// it does not have.
    pub fn property(&mut self, property: Property) -> Ticket<Option<String>> {
        self.request(Request::property(property))
    }

    /// Reads the property called `name` (`leveldb.stats`, for instance), or `None` if there is no
    /// such property. [`property`](LevelDb::property) names the ones that exist.
    pub fn property_raw(&mut self, name: &str) -> Ticket<Option<String>> {
        self.request(Request::property_raw(name))
    }

    /// Takes a snapshot of the current state.
    pub fn snapshot(&mut self) -> Ticket<Snapshot> {
        self.snapshot_with(ReadOptions::default())
    }

    /// Like [`snapshot`](LevelDb::snapshot), with `options`.
    pub fn snapshot_with(&mut self, options: ReadOptions) -> Ticket<Snapshot> {
        self.request(Request::snapshot(options))
    }

    /// Reads as of `snapshot`. The view has the read methods of the database and releases nothing.
    /// The snapshot is released when it and its clones are dropped.
    pub fn at<'a>(&'a mut self, snapshot: &'a Snapshot) -> SnapshotView<'a> {
        SnapshotView::new(self, snapshot)
    }

    /// Opens a cursor over the current state, to step the engine iterator yourself with the methods
    /// of its [`Cursor`]. It points at no entry until moved.
    pub fn cursor(&mut self) -> Ticket<Cursor> {
        self.cursor_with(Bounds::all(), ReadOptions::default())
    }

    /// Like [`cursor`](LevelDb::cursor), for a cursor that only yields the keys in `bounds`, read
    /// with `options`.
    pub fn cursor_with(&mut self, bounds: Bounds, options: ReadOptions) -> Ticket<Cursor> {
        self.request(Request::new_bounded_iterator(None, bounds, options))
    }

    /// Releases `iter`. Its ticket resolves when the engine has closed it, and can be discarded. It
    /// fails with [`ErrorKind::InvalidArgument`](crate::ErrorKind::InvalidArgument) if another
    /// database opened `iter`, which is then released there.
    #[allow(clippy::needless_pass_by_value)]
    pub fn close_iter(&mut self, iter: Cursor) -> Ticket<()> {
        if !iter.is_from(self.releases()) {
            return self.refuse("the cursor belongs to another database");
        }
        self.request(Request::CloseIterator(iter.into_id()))
    }

    pub(crate) fn open_iterator(
        &mut self,
        snapshot: Option<&Snapshot>,
        bounds: Bounds,
        options: ReadOptions,
    ) -> Ticket<Cursor> {
        let snapshot = snapshot.map(Snapshot::engine);
        self.request(Request::new_bounded_iterator(snapshot, bounds, options))
    }

    /// Flushes the memtable to a table and releases the database lock. Later requests fail with
    /// [`ErrorKind::Closed`](crate::ErrorKind::Closed).
    ///
    /// Submitted writes complete, except one stalled on a full level 0, which fails with
    /// [`ErrorKind::Closed`](crate::ErrorKind::Closed) along with the writes behind it. Other waiting requests fail with
    /// [`ErrorKind::Closed`](crate::ErrorKind::Closed). The ticket fails with the error that stopped the flush. The lock is
    /// released either way.
    pub fn close(&mut self) -> Ticket<()> {
        self.request(Request::Close { flush: true })
    }
}
