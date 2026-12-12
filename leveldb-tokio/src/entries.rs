use crate::inner::Inner;
use crate::pending::Pending;
use crate::snapshot::Lease;
use leveldb::cursor::{Entry, Scan, ScanInput, Scanned};
use leveldb::engine::Response;
use leveldb::{ReadOptions, Result};

use futures_core::Stream;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

/// A stream of `Result<Entry>` from [`Db::iter`](crate::Db::iter), [`Db::range`](crate::Db::range) or [`Db::prefix`](crate::Db::prefix).
///
/// It implements [`Stream`], and [`next`](Entries::next) works without a stream extension trait.
/// A read error is the last item. Keeping an entry keeps its page of data alive.
#[must_use = "streams do nothing until they are polled"]
pub struct Entries {
    inner: Arc<Inner>,
    scan: Scan,
    _lease: Option<Arc<Lease>>,
    flight: Option<Pending<Response>>,
}

impl std::fmt::Debug for Entries {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Entries")
            .field("scan", &self.scan)
            .finish_non_exhaustive()
    }
}

impl Entries {
    pub(crate) fn new(inner: Arc<Inner>, scan: Scan, lease: Option<Arc<Lease>>) -> Entries {
        Entries {
            inner,
            scan,
            _lease: lease,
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

    /// Returns the next entry in key order, or `None` once past the last. A read error is the
    /// last item.
    #[allow(clippy::should_implement_trait)]
    pub async fn next(&mut self) -> Option<Result<Entry>> {
        std::future::poll_fn(|cx| Pin::new(&mut *self).poll_next(cx)).await
    }
}

impl Stream for Entries {
    type Item = Result<Entry>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<Entry>>> {
        let this = self.get_mut();
        loop {
            let input = match this.flight.as_mut() {
                None => ScanInput::Next,
                Some(pending) => match Pin::new(pending).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(answer) => {
                        this.flight = None;
                        ScanInput::Answer(answer)
                    }
                },
            };
            match this.scan.poll(input) {
                Scanned::Send(request) => this.flight = Some(this.inner.call(request)),
                Scanned::Item(entry) => return Poll::Ready(Some(Ok(entry))),
                Scanned::Failed(e) => {
                    this.close();
                    return Poll::Ready(Some(Err(e)));
                }
                Scanned::End => {
                    this.close();
                    return Poll::Ready(None);
                }
            }
        }
    }
}

impl Entries {
    fn close(&mut self) {
        if let Some(request) = self.scan.close_request() {
            self.inner.fire(request);
        }
    }
}

impl Drop for Entries {
    fn drop(&mut self) {
        self.close();
    }
}
