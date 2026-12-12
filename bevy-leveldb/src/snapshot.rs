use crate::db::LevelDb;
use crate::ticket::{Release, Releases, Ticket, TicketValue, sealed};
use leveldb::cursor::Bounds;
use leveldb::engine::{FromResponse, Request, Response};
use leveldb::{ReadOptions, Result, SequenceNumber};

use crate::cursor::Cursor;
use std::fmt;
use std::sync::Arc;

struct Lease {
    snapshot: leveldb::engine::Snapshot,
    releases: Releases,
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.releases
            .push(Release::Request(Request::ReleaseSnapshot(self.snapshot)));
    }
}

/// A snapshot of the database. When the last clone is dropped, it submits
/// [`Request::ReleaseSnapshot`](leveldb::engine::Request) the next time the database is driven.
#[derive(Clone)]
pub struct Snapshot {
    lease: Arc<Lease>,
}

impl Snapshot {
    pub(crate) fn engine(&self) -> leveldb::engine::Snapshot {
        self.lease.snapshot
    }

    /// The sequence number of the last write the snapshot sees.
    #[must_use]
    pub fn sequence(&self) -> SequenceNumber {
        self.lease.snapshot.sequence()
    }
}

impl fmt::Debug for Snapshot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Snapshot")
            .field("sequence", &self.sequence())
            .finish()
    }
}

impl sealed::Sealed for Snapshot {}

impl TicketValue for Snapshot {
    fn from_response(response: Response, releases: &Releases) -> Result<Self> {
        <leveldb::engine::Snapshot as FromResponse>::from_response(response)
            .map(|snapshot| Snapshot::leased(snapshot, releases))
    }

    fn from_responses(responses: Vec<Result<Response>>, releases: &Releases) -> Result<Self> {
        <leveldb::engine::Snapshot as FromResponse>::from_responses(responses)
            .map(|snapshot| Snapshot::leased(snapshot, releases))
    }
}

impl Snapshot {
    fn leased(snapshot: leveldb::engine::Snapshot, releases: &Releases) -> Snapshot {
        Snapshot {
            lease: Arc::new(Lease {
                snapshot,
                releases: releases.clone(),
            }),
        }
    }
}

/// The read methods of a [`LevelDb`] as of a snapshot; see [`LevelDb::at`].
#[derive(Debug)]
pub struct SnapshotView<'a> {
    db: &'a mut LevelDb,
    snapshot: &'a Snapshot,
}

impl<'a> SnapshotView<'a> {
    pub(crate) fn new(db: &'a mut LevelDb, snapshot: &'a Snapshot) -> SnapshotView<'a> {
        SnapshotView { db, snapshot }
    }

    pub(crate) fn snapshot(&self) -> &Snapshot {
        self.snapshot
    }

    pub(crate) fn releases(&self) -> &Releases {
        self.db.releases()
    }

    /// Reads the value of `key` as of the snapshot.
    ///
    /// The ticket fails if a table the lookup needs cannot be read or is corrupt, or if the snapshot
    /// is from another database.
    pub fn get(&mut self, key: impl AsRef<[u8]>) -> Ticket<Option<Vec<u8>>> {
        self.get_with(key, ReadOptions::default())
    }

    /// Like [`get`](SnapshotView::get), with `options`.
    pub fn get_with(
        &mut self,
        key: impl AsRef<[u8]>,
        options: ReadOptions,
    ) -> Ticket<Option<Vec<u8>>> {
        self.db
            .request(Request::get(key, Some(self.snapshot.engine()), options))
    }

    /// Reads the values of `keys` as of the snapshot, as [`LevelDb::get_many`] does.
    pub fn get_many(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        self.get_many_with(keys, ReadOptions::default())
    }

    /// Like [`get_many`](SnapshotView::get_many), with `options`.
    pub fn get_many_with(
        &mut self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        options: ReadOptions,
    ) -> Ticket<Vec<Option<Vec<u8>>>> {
        self.db
            .get_many_at(keys, Some(self.snapshot.engine()), options)
    }

    /// Opens a cursor over the snapshot, as [`LevelDb::cursor`] does.
    pub fn cursor(&mut self) -> Ticket<Cursor> {
        self.cursor_with(&Bounds::all(), ReadOptions::default())
    }

    /// Like [`cursor`](SnapshotView::cursor), for a cursor that only yields the keys in `bounds`, read with
    /// `options`.
    pub fn cursor_with(&mut self, bounds: &Bounds, options: ReadOptions) -> Ticket<Cursor> {
        self.db.open_iterator(Some(self.snapshot), bounds, options)
    }
}
