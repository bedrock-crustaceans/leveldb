use std::collections::hash_map::HashMap;

use crate::types::LdbIterator;
use crate::{
    send_response, send_response_result, AsyncDB, Message, Result, Status, StatusCode, WriteBatch,
    DB,
};

pub(crate) const CHANNEL_BUFFER_SIZE: usize = 32;

#[derive(Clone, Copy)]
pub struct SnapshotRef(usize);

/// A reference to a server-side iterator owned by the database thread. Created by
/// `AsyncDB::new_iter()` and advanced via `AsyncIter::next()`.
#[derive(Clone, Copy)]
pub struct IteratorRef(usize);

/// A request sent to the database thread.
pub(crate) enum Request {
    Close,
    Put { key: Vec<u8>, val: Vec<u8> },
    Delete { key: Vec<u8> },
    Write { batch: WriteBatch, sync: bool },
    Flush,
    GetAt { snapshot: SnapshotRef, key: Vec<u8> },
    Get { key: Vec<u8> },
    GetSnapshot,
    DropSnapshot { snapshot: SnapshotRef },
    CompactRange { from: Vec<u8>, to: Vec<u8> },
    NewIter,
    IterNext { iter: IteratorRef },
    DropIter { iter: IteratorRef },
    GetApproximateSizes { ranges: Vec<(Vec<u8>, Vec<u8>)> },
}

/// A response received from the database thread.
pub(crate) enum Response {
    OK,
    Error(Status),
    Value(Option<Vec<u8>>),
    Snapshot(SnapshotRef),
    Iterator(IteratorRef),
    /// The next key/value pair from a server-side iterator, or `None` if exhausted.
    KeyValue(Option<(Vec<u8>, Vec<u8>)>),
    /// Approximate sizes for a set of key ranges.
    Sizes(Vec<u64>),
}

impl AsyncDB {
    pub async fn close(&self) -> Result<()> {
        let r = self.process_request(Request::Close).await?;
        match r {
            Response::OK => Ok(()),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }

    pub async fn put(&self, key: Vec<u8>, val: Vec<u8>) -> Result<()> {
        let r = self.process_request(Request::Put { key, val }).await?;
        match r {
            Response::OK => Ok(()),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }
    pub async fn delete(&self, key: Vec<u8>) -> Result<()> {
        let r = self.process_request(Request::Delete { key }).await?;
        match r {
            Response::OK => Ok(()),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }
    pub async fn write(&self, batch: WriteBatch, sync: bool) -> Result<()> {
        let r = self.process_request(Request::Write { batch, sync }).await?;
        match r {
            Response::OK => Ok(()),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }
    pub async fn flush(&self) -> Result<()> {
        let r = self.process_request(Request::Flush).await?;
        match r {
            Response::OK => Ok(()),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }
    pub async fn get(&self, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let r = self.process_request(Request::Get { key }).await?;
        match r {
            Response::Value(v) => Ok(v),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }
    pub async fn get_at(&self, snapshot: SnapshotRef, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
        let r = self
            .process_request(Request::GetAt { snapshot, key })
            .await?;
        match r {
            Response::Value(v) => Ok(v),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }
    pub async fn get_snapshot(&self) -> Result<SnapshotRef> {
        let r = self.process_request(Request::GetSnapshot).await?;
        match r {
            Response::Snapshot(sr) => Ok(sr),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }
    /// As snapshots returned by `AsyncDB::get_snapshot()` are sort-of "weak references" to an
    /// actual snapshot, they need to be dropped explicitly.
    pub async fn drop_snapshot(&self, snapshot: SnapshotRef) -> Result<()> {
        let r = self
            .process_request(Request::DropSnapshot { snapshot })
            .await?;
        match r {
            Response::OK => Ok(()),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }
    pub async fn compact_range(&self, from: Vec<u8>, to: Vec<u8>) -> Result<()> {
        let r = self
            .process_request(Request::CompactRange { from, to })
            .await?;
        match r {
            Response::OK => Ok(()),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }

    /// Returns the approximate number of bytes of file system space used by keys in each of the
    /// given ranges. Each range is a `(start_key, limit_key)` pair.
    pub async fn get_approximate_sizes(&self, ranges: Vec<(Vec<u8>, Vec<u8>)>) -> Result<Vec<u64>> {
        let r = self
            .process_request(Request::GetApproximateSizes { ranges })
            .await?;
        match r {
            Response::Sizes(s) => Ok(s),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }

    /// Create a new async iterator over the current state of the database. The returned
    /// `AsyncIter` yields key/value pairs in order via its `next()` method. The iterator is
    /// backed by a snapshot taken on the database thread at creation time, so it is not affected
    /// by writes happening after creation.
    pub async fn new_iter(&self) -> Result<AsyncIter> {
        let r = self.process_request(Request::NewIter).await?;
        match r {
            Response::Iterator(it) => Ok(AsyncIter {
                db: self.clone(),
                iter: it,
            }),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }

    pub(crate) async fn iter_next(&self, iter: IteratorRef) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        let r = self.process_request(Request::IterNext { iter }).await?;
        match r {
            Response::KeyValue(kv) => Ok(kv),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }

    /// Drop a server-side iterator. Iterators are dropped automatically when the `AsyncIter`
    /// is dropped, so calling this explicitly is usually not necessary.
    pub(crate) async fn drop_iter(&self, iter: IteratorRef) -> Result<()> {
        let r = self.process_request(Request::DropIter { iter }).await?;
        match r {
            Response::OK => Ok(()),
            Response::Error(s) => Err(s),
            _ => Err(Status {
                code: StatusCode::AsyncError,
                err: "Wrong response type in AsyncDB.".to_string(),
            }),
        }
    }

    pub(crate) fn run_server(mut db: DB, mut recv: impl ReceiverExt<Message>) {
        let mut state = ServerState::default();

        while let Some(message) = recv.blocking_recv() {
            if let Request::Close = message.req {
                // Stop accepting new requests, then drain everything already queued so that no
                // caller is left hanging without a response. Finally, flush and shut down.
                recv.close();
                while let Some(queued) = recv.blocking_recv() {
                    // Reject any further close requests cleanly; otherwise process normally.
                    Self::dispatch(&mut db, &mut state, queued);
                }
                let _ = db.flush();
                send_response(message.resp_channel, Response::OK);
                return;
            }
            Self::dispatch(&mut db, &mut state, message);
        }

        // Channel closed without an explicit Close request (e.g. all handles dropped). Make a
        // best-effort attempt to flush before shutting down.
        let _ = db.flush();
    }

    /// Handle a single request on the database thread, sending the response back to the caller.
    fn dispatch(db: &mut DB, state: &mut ServerState, message: Message) {
        match message.req {
            Request::Close => {
                // A Close that reaches the dispatcher (e.g. while draining) is acknowledged but
                // does not shut down the actor again.
                send_response(message.resp_channel, Response::OK);
            }
            Request::Put { key, val } => {
                let ok = db.put(&key, &val);
                send_response_result(message.resp_channel, ok);
            }
            Request::Delete { key } => {
                let ok = db.delete(&key);
                send_response_result(message.resp_channel, ok);
            }
            Request::Write { batch, sync } => {
                let ok = db.write(batch, sync);
                send_response_result(message.resp_channel, ok);
            }
            Request::Flush => {
                let ok = db.flush();
                send_response_result(message.resp_channel, ok);
            }
            Request::GetAt { snapshot, key } => {
                let snapshot_id = snapshot.0;
                if let Some(snapshot) = state.snapshots.get(&snapshot_id) {
                    let ok = db.get_at(snapshot, &key);
                    match ok {
                        Err(e) => {
                            send_response(message.resp_channel, Response::Error(e));
                        }
                        Ok(v) => {
                            let v_vec = v.map(|bytes| bytes.to_vec());
                            send_response(message.resp_channel, Response::Value(v_vec));
                        }
                    };
                } else {
                    send_response(
                        message.resp_channel,
                        Response::Error(Status {
                            code: StatusCode::AsyncError,
                            err: "Unknown snapshot reference: this is a bug".to_string(),
                        }),
                    );
                }
            }
            Request::Get { key } => {
                // Use a current-state snapshot with get_at() so that read errors are
                // surfaced to the caller instead of being collapsed into `None` (as the
                // sync `DB::get()` would do).
                let snapshot = db.get_snapshot();
                match db.get_at(&snapshot, &key) {
                    Ok(v) => {
                        let v_vec = v.map(|bytes| bytes.to_vec());
                        send_response(message.resp_channel, Response::Value(v_vec));
                    }
                    Err(e) => {
                        send_response(message.resp_channel, Response::Error(e));
                    }
                }
            }
            Request::GetSnapshot => {
                state
                    .snapshots
                    .insert(state.snapshot_counter, db.get_snapshot());
                let sref = SnapshotRef(state.snapshot_counter);
                state.snapshot_counter += 1;
                send_response(message.resp_channel, Response::Snapshot(sref));
            }
            Request::DropSnapshot { snapshot } => {
                state.snapshots.remove(&snapshot.0);
                send_response_result(message.resp_channel, Ok(()));
            }
            Request::CompactRange { from, to } => {
                let ok = db.compact_range(&from, &to);
                send_response_result(message.resp_channel, ok);
            }
            Request::GetApproximateSizes { ranges } => {
                let range_refs: Vec<(&[u8], &[u8])> = ranges
                    .iter()
                    .map(|(s, l)| (s.as_slice(), l.as_slice()))
                    .collect();
                let sizes = db.get_approximate_sizes(&range_refs);
                send_response(message.resp_channel, Response::Sizes(sizes));
            }
            Request::NewIter => match db.new_iter() {
                Ok(iter) => {
                    state.iterators.insert(state.iter_counter, iter);
                    let iref = IteratorRef(state.iter_counter);
                    state.iter_counter += 1;
                    send_response(message.resp_channel, Response::Iterator(iref));
                }
                Err(e) => {
                    send_response(message.resp_channel, Response::Error(e));
                }
            },
            Request::IterNext { iter } => {
                if let Some(it) = state.iterators.get_mut(&iter.0) {
                    let kv = it.next();
                    send_response(message.resp_channel, Response::KeyValue(kv));
                } else {
                    send_response(
                        message.resp_channel,
                        Response::Error(Status {
                            code: StatusCode::AsyncError,
                            err: "Unknown iterator reference: this is a bug".to_string(),
                        }),
                    );
                }
            }
            Request::DropIter { iter } => {
                state.iterators.remove(&iter.0);
                send_response_result(message.resp_channel, Ok(()));
            }
        }
    }
}

/// An asynchronous cursor over the database, backed by a server-side iterator running on the
/// database thread. Obtain one via `AsyncDB::new_iter()`.
///
/// Each call to `next()` sends a request to the database thread, which advances the underlying
/// iterator by one element and returns the next key/value pair (or `None` when exhausted).
///
/// The associated server-side iterator is released automatically when the `AsyncIter` is
/// dropped.
pub struct AsyncIter {
    db: AsyncDB,
    iter: IteratorRef,
}

impl AsyncIter {
    /// Returns the next key/value pair in order, or `Ok(None)` when the iterator is exhausted.
    /// Returns `Err(_)` if an error occurs while talking to the database thread.
    pub async fn next(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        self.db.iter_next(self.iter).await
    }
}

impl Drop for AsyncIter {
    fn drop(&mut self) {
        // Best-effort: tell the database thread to release the server-side iterator. We can't
        // await here, so fire a non-blocking request and ignore the outcome (e.g. if the actor
        // has already shut down).
        self.db.try_drop_iter(self.iter);
    }
}

/// Server-side state owned by the database thread.
#[derive(Default)]
struct ServerState {
    snapshots: HashMap<usize, crate::snapshot::Snapshot>,
    snapshot_counter: usize,
    iterators: HashMap<usize, crate::DBIterator>,
    iter_counter: usize,
}

pub(crate) trait ReceiverExt<T> {
    fn blocking_recv(&mut self) -> Option<T>;
    fn close(&mut self);
}
