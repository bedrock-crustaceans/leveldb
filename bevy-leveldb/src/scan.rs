use crate::db::{At, LevelDb};
use crate::ticket::{DbIterId, Snapshot, Ticket};
use leveldb::cursor::{Bounds, Entry, IterReply, Scan, ScanInput, Scanned};
use leveldb::{Error, ErrorKind, ReadOptions, Result};

use std::ops::RangeBounds;
use std::task::Poll;

enum State {
    Idle,
    Opening(Ticket<DbIterId>),
    Open(DbIterId),
    Stepping(DbIterId, Ticket<IterReply>),
}

/// A scan over a range of keys that a caller advances by polling it on a [`LevelDb`], without
/// blocking, fetching a page of entries at a time.
///
/// Build one with [`LevelDb::range`], [`LevelDb::prefix`] or [`LevelDb::iter`], optionally
/// [`rev`](PagedScan::rev) it, and call [`poll`](PagedScan::poll) whenever the database may have
/// made progress. The scan opens its iterator on the first poll and releases it when it ends or
/// is dropped.
#[must_use = "a scan does nothing until it is polled"]
pub struct PagedScan {
    scan: Scan,
    snapshot: Option<Snapshot>,
    state: State,
}

impl std::fmt::Debug for PagedScan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PagedScan")
            .field("scan", &self.scan)
            .field("snapshot", &self.snapshot)
            .finish_non_exhaustive()
    }
}

impl PagedScan {
    fn new(bounds: Bounds, snapshot: Option<Snapshot>) -> PagedScan {
        let mut scan = Scan::new(bounds);
        if let Some(snapshot) = &snapshot {
            scan = scan.at(snapshot.engine());
        }
        PagedScan {
            scan,
            snapshot,
            state: State::Idle,
        }
    }

    /// Goes from the last key to the first. Call it before the first poll.
    pub fn rev(mut self) -> PagedScan {
        self.scan = self.scan.rev();
        self
    }

    /// Reads with `options`. Call it before the first poll.
    pub fn read_options(mut self, options: ReadOptions) -> PagedScan {
        self.scan = self.scan.read_options(options);
        self
    }

    /// Whether the scan ended, with its last item or with an error.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.scan.is_done()
    }

    /// Advances the scan: `Ready(Some(Ok(entry)))` is the next entry, `Ready(Some(Err(e)))` is
    /// the error that ended the scan, `Ready(None)` is the end, and `Pending` means the answer
    /// of the database is not there yet. Poll again after driving it.
    pub fn poll(&mut self, db: &mut LevelDb) -> Poll<Option<Result<Entry>>> {
        loop {
            let (id, input) = match std::mem::replace(&mut self.state, State::Idle) {
                State::Idle => (None, ScanInput::Next),
                State::Opening(mut ticket) => match db.take(&mut ticket) {
                    None => {
                        self.state = State::Opening(ticket);
                        return Poll::Pending;
                    }
                    Some(Ok(id)) => (Some(id), ScanInput::Opened),
                    Some(Err(e)) => (None, ScanInput::Reply(Err(e))),
                },
                State::Open(id) => (Some(id), ScanInput::Next),
                State::Stepping(id, mut ticket) => match db.take(&mut ticket) {
                    None => {
                        self.state = State::Stepping(id, ticket);
                        return Poll::Pending;
                    }
                    Some(reply) => (Some(id), ScanInput::Reply(reply)),
                },
            };
            match (self.scan.poll(input), id) {
                (Scanned::Open(request), _) => self.state = State::Opening(db.request(request)),
                (Scanned::Send(step), Some(id)) => {
                    let ticket = id.step(db, step);
                    self.state = State::Stepping(id, ticket);
                }
                (Scanned::Send(_), None) => {
                    let e = Error::new(
                        ErrorKind::InvalidArgument,
                        "a scan stepped an iterator that is not open",
                    );
                    return Poll::Ready(Some(Err(e)));
                }
                (Scanned::Item(entry), id) => {
                    if let Some(id) = id {
                        self.state = State::Open(id);
                    }
                    return Poll::Ready(Some(Ok(entry)));
                }
                (Scanned::Failed(e), _) => return Poll::Ready(Some(Err(e))),
                (Scanned::End, _) => return Poll::Ready(None),
            }
        }
    }
}

impl LevelDb {
    /// A scan over every entry; see [`PagedScan`].
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> PagedScan {
        PagedScan::new(Bounds::all(), None)
    }

    /// A scan over the entries whose keys are in `range`; see [`PagedScan`].
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> PagedScan {
        PagedScan::new(Bounds::range(range), None)
    }

    /// A scan over the entries whose keys start with `prefix`; see [`PagedScan`].
    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> PagedScan {
        PagedScan::new(Bounds::prefix(prefix), None)
    }
}

impl At<'_> {
    /// A scan over every entry as of the snapshot; see [`PagedScan`].
    #[allow(clippy::iter_not_returning_iterator)]
    pub fn iter(&self) -> PagedScan {
        self.scan(Bounds::all())
    }

    /// A scan over the entries whose keys are in `range` as of the snapshot.
    pub fn range<K: AsRef<[u8]>>(&self, range: impl RangeBounds<K>) -> PagedScan {
        self.scan(Bounds::range(range))
    }

    /// A scan over the entries whose keys start with `prefix` as of the snapshot.
    pub fn prefix(&self, prefix: impl AsRef<[u8]>) -> PagedScan {
        self.scan(Bounds::prefix(prefix))
    }

    fn scan(&self, bounds: Bounds) -> PagedScan {
        PagedScan::new(bounds, Some(self.snapshot().clone()))
    }
}
