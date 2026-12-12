use crate::pending::{Answer, Pending};
use crate::task::{Command, closed};
use leveldb::engine::{FromResponse, OpId, Request, Response};
use leveldb::{ReadOptions, Result};

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{mpsc, oneshot};

pub(crate) struct Inner {
    commands: mpsc::UnboundedSender<Command>,
    ids: Arc<AtomicU64>,
}

impl Inner {
    pub(crate) fn new(commands: mpsc::UnboundedSender<Command>, ids: Arc<AtomicU64>) -> Inner {
        Inner { commands, ids }
    }

    pub(crate) fn submit(
        &self,
        request: Request,
    ) -> Result<(oneshot::Receiver<Result<Response>>, Option<OpId>)> {
        let (reply, answer) = oneshot::channel();
        let op = self.next_op();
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

    pub(crate) fn next_op(&self) -> OpId {
        OpId(self.ids.fetch_add(1, Ordering::Relaxed))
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
        let mut keys = keys.into_iter().enumerate().collect::<Vec<_>>();
        keys.sort_unstable_by(|(_, a), (_, b)| a.as_ref().cmp(b.as_ref()));
        let answers = keys
            .into_iter()
            .map(|(at, key)| Ok((at, self.answer(Request::get(key, snapshot, options))?)))
            .collect::<Result<Vec<_>>>();
        match answers {
            Ok(mut answers) => {
                answers.sort_unstable_by_key(|&(at, _)| at);
                let answers = answers.into_iter().map(|(_, answer)| answer).collect();
                Pending::many(answers, <Vec<Option<Vec<u8>>>>::from_responses)
            }
            Err(e) => Pending::failed(e),
        }
    }

    pub(crate) fn answer(&self, request: Request) -> Result<Answer> {
        self.submit(request)
            .map(|(receiver, cancel)| Answer::new(receiver, self.commands.clone(), cancel))
    }
}
