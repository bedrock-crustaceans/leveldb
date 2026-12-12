use crate::cursor::{Bounds, Entry, Page, PageBuilder};
use crate::engine::{FromResponse, IterId, IterStep, Request, Response, Snapshot};
use crate::options::ReadOptions;
use crate::util::direction::Direction;
use crate::util::error::{Error, ErrorKind, Result};

/// The answer to an [`IterStep`]: an entry for a seek, a page for a movement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IterReply {
    /// The entry a seek landed on, or `None` if there is none.
    Entry(Option<Entry>),
    /// The entries a movement went over.
    Page(Page),
}

/// The entries a [`Pager`] asks for in each page unless told otherwise.
pub const PAGE_ENTRIES: usize = 128;
/// The bytes of keys and values after which a [`Pager`] page is complete unless told otherwise.
pub const PAGE_BYTES: usize = 64 * 1024;

/// A movement of a [`Pager`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Move {
    /// To the first entry.
    First,
    /// To the last entry.
    Last,
    /// To the first entry at or after the key.
    Seek(Vec<u8>),
    /// To the following entry.
    Next,
    /// To the preceding entry.
    Prev,
}

/// What a [`Pager`] needs to answer a movement.
#[derive(Debug)]
pub enum Plan {
    /// The movement is done: whether the cursor points at an entry, which
    /// [`Pager::current`] returns.
    Ready(bool),
    /// Perform this step on the engine iterator and hand the result to [`Pager::accept`].
    Send(IterStep),
}

/// A cursor over an engine iterator that fetches a page of entries at a time.
///
/// [`start`](Pager::start) a movement, perform the step it asks for on the iterator, and
/// [`accept`](Pager::accept) the result, until the plan is [`Plan::Ready`].
#[derive(Debug)]
pub struct Pager {
    page: Page,
    at: Option<usize>,
    direction: Direction,
    ran_out: bool,
    started: bool,
    fetching: Option<Direction>,
    then: Option<Direction>,
    max_entries: usize,
    max_bytes: usize,
}

impl Default for Pager {
    fn default() -> Pager {
        Pager::new()
    }
}

impl Pager {
    /// Creates a cursor that has not moved yet, with pages of [`PAGE_ENTRIES`] entries or
    /// [`PAGE_BYTES`] bytes.
    #[must_use]
    pub fn new() -> Pager {
        Pager::with_page(PAGE_ENTRIES, PAGE_BYTES)
    }

    /// Like [`new`](Pager::new), with pages of at most `max_entries` entries, or `max_bytes`
    /// bytes of keys and values.
    #[must_use]
    pub fn with_page(max_entries: usize, max_bytes: usize) -> Pager {
        Pager {
            page: Page::new(),
            at: None,
            direction: Direction::Forward,
            ran_out: false,
            started: false,
            fetching: None,
            then: None,
            max_entries,
            max_bytes,
        }
    }

    /// The entry the cursor points at, if any.
    #[must_use]
    pub fn current(&self) -> Option<(&[u8], &[u8])> {
        self.page.get(self.at?)
    }

    /// The entry the cursor points at as slices of its page, if any. Keeping them keeps the
    /// page's buffer alive.
    #[must_use]
    pub fn current_entry(&self) -> Option<Entry> {
        self.page.get_entry(self.at?)
    }

    /// Begins a movement.
    pub fn start(&mut self, movement: Move) -> Plan {
        self.then = None;
        self.fetching = None;
        match movement {
            Move::First => Plan::Send(IterStep::SeekFirst),
            Move::Last => Plan::Send(IterStep::SeekLast),
            Move::Seek(key) => Plan::Send(IterStep::Seek(key)),
            Move::Next => self.go(Direction::Forward),
            Move::Prev => self.go(Direction::Backward),
        }
    }

    fn go(&mut self, direction: Direction) -> Plan {
        if !self.started {
            return Plan::Send(self.fetch(direction));
        }
        let Some(at) = self.at else {
            return Plan::Ready(false);
        };
        let buffered = at + 1 < self.page.len();
        if self.direction == direction || (!buffered && !self.ran_out) {
            if buffered {
                self.at = Some(at + 1);
                return Plan::Ready(true);
            }
            if self.ran_out {
                self.at = None;
                return Plan::Ready(false);
            }
            return Plan::Send(self.fetch(direction));
        }
        let key = self.page.get(at).map(|(key, _)| key.to_vec());
        self.then = Some(direction);
        Plan::Send(IterStep::Seek(key.unwrap_or_default()))
    }

    fn fetch(&mut self, direction: Direction) -> IterStep {
        self.fetching = Some(direction);
        let (max_entries, max_bytes) = (self.max_entries, self.max_bytes);
        match direction {
            Direction::Forward => IterStep::Next {
                max_entries,
                max_bytes,
            },
            Direction::Backward => IterStep::Prev {
                max_entries,
                max_bytes,
            },
        }
    }

    /// Takes the result of the step a plan asked for and returns the next plan.
    ///
    /// # Errors
    ///
    /// Fails with the error of the step. The cursor then points at no entry, and moving it again
    /// ends it until it is repositioned with a seek.
    pub fn accept(&mut self, reply: Result<IterReply>) -> Result<Plan> {
        match reply {
            Ok(IterReply::Entry(entry)) => {
                self.started = true;
                self.ran_out = entry.is_none();
                let mut page = PageBuilder::new();
                if let Some((key, value)) = &entry {
                    page.push(key, value);
                }
                self.page = page.finish(false);
                self.at = entry.is_some().then_some(0);
                match self.then.take() {
                    Some(direction) if entry.is_some() => Ok(Plan::Send(self.fetch(direction))),
                    _ => Ok(Plan::Ready(entry.is_some())),
                }
            }
            Ok(IterReply::Page(page)) => {
                let Some(direction) = self.fetching.take() else {
                    self.fail();
                    return Err(Error::new(
                        ErrorKind::InvalidArgument,
                        "unexpected iterator answer",
                    ));
                };
                self.started = true;
                self.direction = direction;
                self.ran_out = page.exhausted;
                self.at = (!page.is_empty()).then_some(0);
                self.page = page;
                Ok(Plan::Ready(self.at.is_some()))
            }
            Err(e) => {
                self.fail();
                Err(e)
            }
        }
    }

    fn fail(&mut self) {
        self.at = None;
        self.page = Page::new();
        self.started = true;
        self.then = None;
        self.fetching = None;
    }
}

/// What a host tells a [`Scan`] when it polls it.
#[derive(Debug)]
pub enum ScanInput {
    /// Begin the next item.
    Next,
    /// The answer to the request the last poll asked for.
    Answer(Result<Response>),
}

/// What a [`Scan`] needs to produce its next item.
#[derive(Debug)]
pub enum Scanned {
    /// Submit this request to the engine and hand its answer to [`Scan::poll`] as a
    /// [`ScanInput::Answer`].
    Send(Request),
    /// The next entry.
    Item(Entry),
    /// A read error, the last item.
    Failed(Error),
    /// The scan ended.
    End,
}

/// A scan over all entries in a range, forward or in reverse, fetching a page at a time.
///
/// Build it with [`new`](Scan::new) and the builder methods, then [`poll`](Scan::poll) it with
/// [`ScanInput::Next`] to begin each item. Submit each request a poll asks for and poll again with
/// its answer, until the poll yields an item or ends.
///
/// The scan opens an engine iterator and remembers its id. When the scan ends or is abandoned the
/// host must submit [`close_request`](Scan::close_request), if it returns one. Until then the
/// iterator counts against [`Options::max_iterators`](crate::Options::max_iterators).
#[derive(Debug, Default)]
pub struct Scan {
    pager: Pager,
    bounds: Bounds,
    options: ReadOptions,
    snapshot: Option<Snapshot>,
    reverse: bool,
    opening: Opening,
    started: bool,
    done: bool,
}

#[derive(Debug, Default, PartialEq, Eq)]
enum Opening {
    #[default]
    Closed,
    Asked,
    Open(IterId),
}

impl Scan {
    /// Creates a scan over the entries in `bounds`, from the first to the last.
    #[must_use]
    pub fn new(bounds: Bounds) -> Scan {
        Scan {
            bounds,
            ..Scan::default()
        }
    }

    /// Flips the direction. Call it before the first poll.
    #[must_use]
    pub fn rev(mut self) -> Scan {
        self.reverse = !self.reverse;
        self
    }

    /// Reads with `options`. Call it before the first poll.
    #[must_use]
    pub fn read_options(mut self, options: ReadOptions) -> Scan {
        self.options = options;
        self
    }

    /// Reads as of `snapshot`, which the caller keeps alive until the scan ends. Call it before
    /// the first poll.
    #[must_use]
    pub fn at(mut self, snapshot: Snapshot) -> Scan {
        self.snapshot = Some(snapshot);
        self
    }

    /// Whether the scan ended.
    #[must_use]
    pub fn is_done(&self) -> bool {
        self.done
    }

    /// The request that closes the engine iterator, once, if the scan opened one. Submit it when
    /// the scan ends, fails or is dropped.
    pub fn close_request(&mut self) -> Option<Request> {
        match std::mem::replace(&mut self.opening, Opening::Closed) {
            Opening::Open(id) => {
                self.done = true;
                Some(Request::CloseIterator(id))
            }
            opening => {
                self.opening = opening;
                None
            }
        }
    }

    /// Produces the next item from `input`: the answer to what the last call asked for, or
    /// [`ScanInput::Next`] to begin an item.
    pub fn poll(&mut self, input: ScanInput) -> Scanned {
        if self.done {
            return Scanned::End;
        }
        let plan = match (&self.opening, input) {
            (Opening::Closed, _) => {
                self.opening = Opening::Asked;
                return Scanned::Send(Request::new_bounded_iterator(
                    self.snapshot,
                    &self.bounds,
                    self.options,
                ));
            }
            (Opening::Asked, ScanInput::Answer(Ok(Response::Iterator(id)))) => {
                self.opening = Opening::Open(id);
                Ok(self.begin())
            }
            (Opening::Asked, ScanInput::Answer(Err(e))) => Err(e),
            (Opening::Asked, _) => Err(Error::new(
                ErrorKind::InvalidArgument,
                "a scan was polled before its iterator opened",
            )),
            (Opening::Open(_), ScanInput::Next) => Ok(self.begin()),
            (Opening::Open(_), ScanInput::Answer(answer)) => {
                self.pager.accept(answer.and_then(IterReply::from_response))
            }
        };
        match plan {
            Ok(Plan::Send(step)) => match self.opening {
                Opening::Open(id) => Scanned::Send(Request::step(id, step)),
                _ => self.fail(Error::new(
                    ErrorKind::Internal,
                    "a scan stepped without an iterator",
                )),
            },
            Ok(Plan::Ready(true)) => match self.pager.current_entry() {
                Some(entry) => Scanned::Item(entry),
                None => self.finish(),
            },
            Ok(Plan::Ready(false)) => self.finish(),
            Err(e) => self.fail(e),
        }
    }

    fn fail(&mut self, error: Error) -> Scanned {
        self.done = true;
        Scanned::Failed(error)
    }

    fn begin(&mut self) -> Plan {
        let movement = match (std::mem::replace(&mut self.started, true), self.reverse) {
            (false, false) => Move::First,
            (false, true) => Move::Last,
            (true, false) => Move::Next,
            (true, true) => Move::Prev,
        };
        self.pager.start(movement)
    }

    fn finish(&mut self) -> Scanned {
        self.done = true;
        Scanned::End
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::snapshot::SnapshotList;
    use crate::util::types::SequenceNumber;
    use bytes::Bytes;

    #[test]
    fn scan_opens_its_iterator_with_its_bounds_first() {
        let snapshot = SnapshotList::new(1).new_snapshot(SequenceNumber::of(7));
        let options = ReadOptions {
            wait_for_pending_writes: true,
            ..ReadOptions::default()
        };
        let mut scan = Scan::new(Bounds::prefix(b"a"))
            .rev()
            .read_options(options)
            .at(snapshot);
        let Scanned::Send(request) = scan.poll(ScanInput::Next) else {
            panic!("a scan opens first");
        };
        let Request::NewIterator {
            snapshot: Some(at),
            bounds,
            options: read,
        } = request
        else {
            panic!("a scan opens a bounded iterator");
        };
        assert_eq!((at, read), (snapshot, options));
        assert_eq!(bounds, Bounds::prefix(b"a"));
        let Scanned::Send(Request::Iter {
            id,
            step: IterStep::SeekLast,
        }) = scan.poll(ScanInput::Answer(Ok(Response::Iterator(IterId(3)))))
        else {
            panic!("a reverse scan seeks to the last entry");
        };
        assert_eq!(id, IterId(3));
        assert!(matches!(
            scan.close_request(),
            Some(Request::CloseIterator(IterId(3)))
        ));
        assert!(scan.close_request().is_none());
        assert!(matches!(scan.poll(ScanInput::Next), Scanned::End));
    }

    #[test]
    fn scan_fails_with_the_error_of_opening_its_iterator() {
        let mut scan = Scan::default();
        assert!(matches!(scan.poll(ScanInput::Next), Scanned::Send(_)));
        let failed = scan.poll(ScanInput::Answer(Err(Error::new(ErrorKind::Io, "open"))));
        assert!(matches!(failed, Scanned::Failed(e) if e.kind() == ErrorKind::Io));
        assert!(scan.is_done());
        assert!(matches!(scan.poll(ScanInput::Next), Scanned::End));

        let mut scan = Scan::default();
        assert!(scan.close_request().is_none());
        assert!(matches!(scan.poll(ScanInput::Next), Scanned::Send(_)));
        let failed = scan.poll(ScanInput::Answer(Ok(Response::Entry(None))));
        assert!(matches!(failed, Scanned::Failed(e) if e.kind() == ErrorKind::InvalidArgument));
    }

    fn page_of(entries: &[(&[u8], &[u8])], exhausted: bool) -> IterReply {
        let mut page = PageBuilder::new();
        for (key, value) in entries {
            page.push(key, value);
        }
        IterReply::Page(page.finish(exhausted))
    }

    #[test]
    fn pager_serves_a_page_in_place_and_seeks_back_on_a_direction_change() {
        let mut pager = Pager::with_page(3, 1024);
        assert!(matches!(
            pager.start(Move::Next),
            Plan::Send(IterStep::Next { .. })
        ));
        let reply = page_of(&[(b"a", b"1"), (b"b", b"2"), (b"c", b"3")], false);
        assert!(matches!(pager.accept(Ok(reply)), Ok(Plan::Ready(true))));
        assert_eq!(pager.current(), Some((&b"a"[..], &b"1"[..])));
        assert!(matches!(pager.start(Move::Next), Plan::Ready(true)));
        assert_eq!(pager.current(), Some((&b"b"[..], &b"2"[..])));
        let Plan::Send(IterStep::Seek(key)) = pager.start(Move::Prev) else {
            panic!("a direction change seeks back to the cursor");
        };
        assert_eq!(key, b"b".to_vec());
        let sought = IterReply::Entry(Some((Bytes::from_static(b"b"), Bytes::from_static(b"2"))));
        assert!(matches!(
            pager.accept(Ok(sought)),
            Ok(Plan::Send(IterStep::Prev { .. }))
        ));
        let behind = page_of(&[(b"a", b"1")], true);
        assert!(matches!(pager.accept(Ok(behind)), Ok(Plan::Ready(true))));
        assert_eq!(pager.current(), Some((&b"a"[..], &b"1"[..])));
        assert!(matches!(pager.start(Move::Prev), Plan::Ready(false)));
        assert_eq!(pager.current(), None);
    }
}
