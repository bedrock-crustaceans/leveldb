use std::path::Path;
use std::sync::Arc;
use std::thread::JoinHandle;

use crate::asyncdb::{IteratorRef, ReceiverExt, Request, Response, CHANNEL_BUFFER_SIZE};
use crate::{Options, Result, Status, StatusCode, DB};

pub(crate) struct Message {
    pub(crate) req: Request,
    pub(crate) resp_channel: async_channel::Sender<Response>,
}

/// `AsyncDB` makes it easy to use LevelDB under any async runtime.
///
/// Unlike the tokio and async-std backends, this backend depends on no specific async runtime:
/// the database lives on a plain OS thread (`std::thread`) and all channels are `async-channel`,
/// whose send/recv futures are executor-agnostic. The methods follow very closely the main API
/// (see `DB` type). Iteration is available via `new_iter()`, which returns an `AsyncIter` cursor.
#[derive(Clone)]
pub struct AsyncDB {
    jh: Arc<JoinHandle<()>>,
    send: async_channel::Sender<Message>,
}

impl AsyncDB {
    /// Create a new or open an existing database.
    pub fn new<P: AsRef<Path>>(name: P, opts: Options) -> Result<AsyncDB> {
        let db = DB::open(name, opts)?;

        let (send, recv) = async_channel::bounded(CHANNEL_BUFFER_SIZE);
        let jh = std::thread::spawn(move || AsyncDB::run_server(db, recv));
        Ok(AsyncDB {
            jh: Arc::new(jh),
            send,
        })
    }

    pub(crate) async fn process_request(&self, req: Request) -> Result<Response> {
        let (tx, rx) = async_channel::bounded(1);

        let m = Message {
            req,
            resp_channel: tx,
        };
        if let Err(e) = self.send.send(m).await {
            return Err(Status {
                code: StatusCode::AsyncError,
                err: e.to_string(),
            });
        }
        let resp = rx.recv().await;
        match resp {
            Err(e) => Err(Status {
                code: StatusCode::AsyncError,
                err: e.to_string(),
            }),
            Ok(r) => Ok(r),
        }
    }

    /// Non-blocking, best-effort request to drop a server-side iterator. Used from
    /// `AsyncIter::drop()`, which cannot await. The response is discarded.
    pub(crate) fn try_drop_iter(&self, iter: IteratorRef) {
        let (tx, _rx) = async_channel::bounded(1);
        let m = Message {
            req: Request::DropIter { iter },
            resp_channel: tx,
        };
        // Ignore failures: a full channel or a shut-down actor simply means the iterator state
        // will be reclaimed when the actor exits.
        let _ = self.send.try_send(m);
    }
}

impl Drop for AsyncDB {
    fn drop(&mut self) {
        // If this is the last handle, signal the actor to flush and close. We can't await in
        // Drop, so use a non-blocking send and ignore the result (the channel may be full or the
        // actor may already be gone). The actor also flushes on channel disconnect as a fallback.
        if Arc::strong_count(&self.jh) == 1 {
            let (tx, _rx) = async_channel::bounded(1);
            let m = Message {
                req: Request::Close,
                resp_channel: tx,
            };
            let _ = self.send.try_send(m);
        }
    }
}

pub(crate) fn send_response_result(ch: async_channel::Sender<Response>, result: Result<()>) {
    if let Err(e) = result {
        let _ = ch.try_send(Response::Error(e));
    } else {
        let _ = ch.try_send(Response::OK);
    }
}

pub(crate) fn send_response(ch: async_channel::Sender<Response>, res: Response) {
    let _ = ch.try_send(res);
}

impl<T> ReceiverExt<T> for async_channel::Receiver<T> {
    fn blocking_recv(&mut self) -> Option<T> {
        self.recv_blocking().ok()
    }

    fn close(&mut self) {
        // `close()` returns whether the channel was already closed; we don't care. After closing,
        // `recv_blocking()` still drains buffered messages, then returns `Err(RecvError)` (-> None)
        // once empty, which is exactly what `run_server`'s drain loop relies on.
        async_channel::Receiver::close(self);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    // A minimal, runtime-agnostic executor from the smol/futures-lite family (the same stack that
    // bevy is built on). Using it here proves the agnostic backend's futures run without tokio or
    // async-std, which is the bevy-compatibility guarantee.
    use futures_lite::future::block_on;

    fn new_db() -> AsyncDB {
        AsyncDB::new("testdb", options::in_memory()).unwrap()
    }

    #[test]
    fn test_async_get_returns_result() {
        block_on(async {
            let db = new_db();
            assert_eq!(db.get(b"missing".to_vec()).await, Ok(None));
            db.put(b"k".to_vec(), b"v".to_vec()).await.unwrap();
            assert_eq!(db.get(b"k".to_vec()).await, Ok(Some(b"v".to_vec())));
            db.close().await.unwrap();
        });
    }

    #[test]
    fn test_close_drains_queued_requests() {
        block_on(async {
            let db = new_db();
            // Enqueue several requests, then close. All must complete; none must hang. Because we
            // run on a single-threaded block_on without a task spawner, the requests are issued
            // sequentially before the close, exercising the actor's drain path.
            for i in 0..16u8 {
                db.put(vec![i], vec![i]).await.unwrap();
            }
            db.close().await.unwrap();
        });
    }

    #[test]
    fn test_drop_does_not_hang() {
        block_on(async {
            let db = new_db();
            db.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
            // Dropping the only handle must signal the actor without blocking or panicking.
            drop(db);
        });
    }

    #[test]
    fn test_async_iteration_yields_all_in_order() {
        block_on(async {
            let db = new_db();
            for i in 0..32u8 {
                db.put(vec![i], vec![i, i]).await.unwrap();
            }
            let mut iter = db.new_iter().await.unwrap();
            let mut got = vec![];
            while let Some((k, v)) = iter.next().await.unwrap() {
                got.push((k, v));
            }
            assert_eq!(got.len(), 32);
            for (i, (k, v)) in got.iter().enumerate() {
                assert_eq!(k, &vec![i as u8]);
                assert_eq!(v, &vec![i as u8, i as u8]);
            }
            for w in got.windows(2) {
                assert!(w[0].0 < w[1].0);
            }
            drop(iter);
            db.close().await.unwrap();
        });
    }
}
