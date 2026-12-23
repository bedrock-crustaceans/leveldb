use crate::pending::{Answer, Pending};
use crate::task::{Command, closed};
use leveldb::engine::{FromResponse, OpId, Request, Response};
use leveldb::{Error, ReadOptions, Result};

use arc_swap::ArcSwapOption;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{mpsc, oneshot};

#[derive(Default)]
pub(crate) struct Shared {
    ids: AtomicU64,
    error: ArcSwapOption<Error>,
}

impl Shared {
    pub(crate) fn next_op(&self) -> OpId {
        OpId(self.ids.fetch_add(1, Ordering::Relaxed))
    }

    pub(crate) fn error(&self) -> Option<Error> {
        self.error.load().as_deref().cloned()
    }

    pub(crate) fn publish_error(&self, error: Option<&Error>) {
        if error.is_some() || self.error.load().is_some() {
            self.error.store(error.cloned().map(Arc::new));
        }
    }
}

pub(crate) struct Inner {
    commands: mpsc::UnboundedSender<Command>,
    shared: Arc<Shared>,
}

impl Inner {
    pub(crate) fn new(commands: mpsc::UnboundedSender<Command>, shared: Arc<Shared>) -> Inner {
        Inner { commands, shared }
    }

    pub(crate) fn error(&self) -> Option<Error> {
        self.shared.error()
    }

    pub(crate) fn submit(
        &self,
        request: Request,
    ) -> Result<(oneshot::Receiver<Result<Response>>, Option<OpId>)> {
        let (reply, answer) = oneshot::channel();
        let op = self.shared.next_op();
        let cancellable = request.is_cancellable();
        self.commands
            .send(Command::Submit {
                op,
                request,
                reply: Some(reply),
            })
            .map_err(|_| closed())?;
        Ok((answer, cancellable.then_some(op)))
    }

    pub(crate) fn fire(&self, request: Request) {
        let _ = self.commands.send(Command::Fire(request));
    }

    pub(crate) fn call<T: FromResponse + 'static>(&self, request: Request) -> Pending<T> {
        match self.answer(request) {
            Ok(answer) => Pending::single(answer, T::from_response),
            Err(e) => Pending::failed(e),
        }
    }

    pub(crate) fn get_many(
        &self,
        keys: impl IntoIterator<Item = impl AsRef<[u8]>>,
        snapshot: Option<leveldb::engine::Snapshot>,
        options: ReadOptions,
    ) -> Pending<Vec<Option<Vec<u8>>>> {
        let answers = Request::get_many(keys, snapshot, options, |request| self.answer(request))
            .into_iter()
            .collect::<Result<Vec<_>>>();
        match answers {
            Ok(answers) => Pending::many(answers, <Vec<Option<Vec<u8>>>>::from_responses),
            Err(e) => Pending::failed(e),
        }
    }

    pub(crate) fn answer(&self, request: Request) -> Result<Answer> {
        self.submit(request)
            .map(|(receiver, cancel)| Answer::new(receiver, self.commands.clone(), cancel))
    }
}
