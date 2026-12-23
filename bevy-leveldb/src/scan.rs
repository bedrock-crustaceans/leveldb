use crate::db::LevelDb;
use crate::snapshot::{Snapshot, SnapshotView};
use crate::ticket::{Release, Releases, Ticket};
use leveldb::cursor::{Bounds, Entry, Scan, ScanInput, Scanned};
use leveldb::engine::Response;
use leveldb::{Error, ErrorKind, ReadOptions, Result};

use std::ops::RangeBounds;
use std::task::Poll;

/// A scan over a range of keys, advanced by polling it on a [`LevelDb`] without blocking. It fetches
/// a page of entries at a time.
///
/// Build one with [`LevelDb::range`], [`LevelDb::prefix`] or [`LevelDb::iter`], optionally
/// [`rev`](Entries::rev) it, and call [`poll`](Entries::poll) whenever the database may have made
/// progress. The iterator opens on the first poll and is released when the scan ends or is dropped.
#[must_use = "a scan does nothing until it is polled"]
pub struct Entries {
    scan: Scan,
    snapshot: Option<Snapshot>,
    releases: Releases,
    flight: Option<Ticket<Response>>,
}

impl std::fmt::Debug for Entries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Entries")
            .field("scan", &self.scan)
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}

impl Entries {
    fn new(bounds: Bounds, snapshot: Option<Snapshot>, releases: &Releases) -> Entries {
        let mut scan = Scan::new(bounds);
        if let Some(snapshot) = &snapshot {
            scan = scan.at(snapshot.engine());
        }
        Entries {
            scan,
            snapshot,
            releases: releases.clone(),
            flight: None,
        }
    }

    /// Goes from the last key to the first. Call it before the first poll.
    pub fn rev(mut self) -> Entries {
        self.scan = std::mem::take(&mut self.scan).rev();
        self
    }

    /// Reads with `options`. Call it before the first poll.
    pub fn read_options(mut self, options: ReadOptions) -> Entries {
        self.scan = std::mem::take(&mut self.scan).read_options(options);
        self
    }

    /// Whether the scan ended, with its last item or with an error.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.scan.is_done()
    }

    /// Advances the scan. `Ready(Some(Ok(entry)))` is the next entry, `Ready(Some(Err(e)))` is the
    /// error that ended the scan, `Ready(None)` is the end, and `Pending` means the answer is not
    /// there yet. Poll again after driving the database.
    ///
    /// Polling with another database than the one the scan came from fails with
    /// [`ErrorKind::InvalidArgument`] and leaves the scan as it was.
    pub fn poll(&mut self, db: &mut LevelDb) -> Poll<Option<Result<Entry>>> {
        if !self.releases.same(db.releases()) {
            return Poll::Ready(Some(Err(Error::new(
                ErrorKind::InvalidArgument,
                "the scan belongs to another database",
            ))));
        }
        loop {
            let input = match self.flight.as_mut() {
                None => ScanInput::Next,
                Some(ticket) => match db.take(ticket) {
                    None => return Poll::Pending,
                    Some(answer) => {
                        self.flight = None;
                        ScanInput::Answer(answer)
                    }
                },
            };
            match self.scan.poll(input) {
                Scanned::Send(request) => self.flight = Some(db.request(request)),
                Scanned::Item(entry) => return Poll::Ready(Some(Ok(entry))),
                Scanned::Failed(e) => {
                    self.close();
                    return Poll::Ready(Some(Err(e)));
                }
                Scanned::End => {
                    self.close();
                    return Poll::Ready(None);
                }
            }
        }
    }

    fn close(&mut self) {
        if let Some(request) = self.scan.close_request() {
            self.releases.push(Release::Request(request));
        }
    }
}

impl Drop for Entries {
    fn drop(&mut self) {
        self.close();
    }
}

impl LevelDb {
    /// A scan over every entry; see [`Entries`].
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> Entries {
        Entries::new(Bounds::all(), None, self.releases())
    }

    /// A scan over the entries whose keys are in `range`; see [`Entries`]. Use
    /// [`iter`](LevelDb::iter) for every entry.
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Entries {
        Entries::new(Bounds::range(range), None, self.releases())
    }

    /// A scan over the entries whose keys start with `prefix`; see [`Entries`].
    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> Entries {
        Entries::new(Bounds::prefix(prefix), None, self.releases())
    }
}

impl SnapshotView<'_> {
    /// A scan over every entry as of the snapshot; see [`Entries`].
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> Entries {
        self.scan(Bounds::all())
    }

    /// A scan over the entries whose keys are in `range` as of the snapshot.
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> Entries {
        self.scan(Bounds::range(range))
    }

    /// A scan over the entries whose keys start with `prefix` as of the snapshot.
    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> Entries {
        self.scan(Bounds::prefix(prefix))
    }

    fn scan(&self, bounds: Bounds) -> Entries {
        Entries::new(bounds, Some(self.snapshot().clone()), self.releases())
    }
}
