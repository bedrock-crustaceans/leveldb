use std::path::Path;
use std::sync::Arc;

use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::{spawn_blocking, JoinHandle};

use crate::asyncdb::ReceiverExt;
use crate::asyncdb::CHANNEL_BUFFER_SIZE;
use crate::asyncdb::{IteratorRef, Request, Response};
use crate::{Options, Result, Status, StatusCode, DB};

pub(crate) struct Message {
    pub(crate) req: Request,
    pub(crate) resp_channel: oneshot::Sender<Response>,
}

/// `AsyncDB` makes it easy to use LevelDB in a tokio runtime.
/// The methods follow very closely the main API (see `DB` type). Iteration is available via
/// `new_iter()`, which returns an `AsyncIter` cursor.
#[derive(Clone)]
pub struct AsyncDB {
    jh: Arc<JoinHandle<()>>,
    send: mpsc::Sender<Message>,
}

impl AsyncDB {
    /// Create a new or open an existing database.
    pub fn new<P: AsRef<Path>>(name: P, opts: Options) -> Result<AsyncDB> {
        let db = DB::open(name, opts)?;
        let (send, recv) = mpsc::channel(CHANNEL_BUFFER_SIZE);

        let jh = spawn_blocking(move || AsyncDB::run_server(db, recv));
        Ok(AsyncDB {
            jh: Arc::new(jh),
            send,
        })
    }
    pub(crate) async fn process_request(&self, req: Request) -> Result<Response> {
        let (tx, rx) = oneshot::channel();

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
        let resp = rx.await;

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
        let (tx, _rx) = oneshot::channel();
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
            let (tx, _rx) = oneshot::channel();
            let m = Message {
                req: Request::Close,
                resp_channel: tx,
            };
            let _ = self.send.try_send(m);
        }
    }
}

pub(crate) fn send_response_result(ch: oneshot::Sender<Response>, result: Result<()>) {
    if let Err(e) = result {
        ch.send(Response::Error(e)).ok();
    } else {
        ch.send(Response::OK).ok();
    }
}

pub(crate) fn send_response(ch: oneshot::Sender<Response>, res: Response) {
    ch.send(res).ok();
}

impl<T> ReceiverExt<T> for mpsc::Receiver<T> {
    fn blocking_recv(&mut self) -> Option<T> {
        self.blocking_recv()
    }

    fn close(&mut self) {
        mpsc::Receiver::close(self);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::options;
    use std::future::Future;

    fn new_db() -> AsyncDB {
        AsyncDB::new("testdb", options::in_memory()).unwrap()
    }

    /// Run an async test body on a multi-thread runtime (the crate only enables tokio's `rt` and
    /// `sync` features, not the test macros, so the runtime is built explicitly).
    fn block_on<F: Future>(f: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    #[test]
    fn test_async_get_returns_result() {
        block_on(async {
            let db = new_db();
            // Missing key returns Ok(None), present key returns Ok(Some(..)).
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
            // Enqueue several requests, then close. All must complete with a response, and none
            // must hang.
            let mut handles = vec![];
            for i in 0..16u8 {
                let db = db.clone();
                handles.push(tokio::spawn(async move { db.put(vec![i], vec![i]).await }));
            }
            db.close().await.unwrap();
            for h in handles {
                // Each queued request either succeeded or got a clean error; none should hang.
                let _ = h.await.unwrap();
            }
        });
    }

    #[test]
    fn test_drop_does_not_hang() {
        block_on(async {
            let db = new_db();
            db.put(b"a".to_vec(), b"1".to_vec()).await.unwrap();
            // Dropping the only handle must signal the actor without blocking or panicking.
            drop(db);
            tokio::task::yield_now().await;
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
            // Verify keys are strictly increasing (in order).
            for w in got.windows(2) {
                assert!(w[0].0 < w[1].0);
            }
            drop(iter);
            db.close().await.unwrap();
        });
    }
}
