use crate::task::{Command, closed};
use leveldb::engine::{OpId, Response};
use leveldb::{Error, Result};

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::sync::{mpsc, oneshot};

pub(crate) struct Answer {
    receiver: oneshot::Receiver<Result<Response>>,
    commands: mpsc::UnboundedSender<Command>,
    cancel: Option<OpId>,
    answered: bool,
}

impl Answer {
    pub(crate) fn new(
        receiver: oneshot::Receiver<Result<Response>>,
        commands: mpsc::UnboundedSender<Command>,
        cancel: Option<OpId>,
    ) -> Answer {
        Answer {
            receiver,
            commands,
            cancel,
            answered: false,
        }
    }
}

impl Future for Answer {
    type Output = Result<Response>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let answer = Pin::new(&mut self.receiver).poll(cx);
        if answer.is_ready() {
            self.answered = true;
        }
        answer.map(|answer| answer.map_err(|_| closed())?)
    }
}

impl Drop for Answer {
    fn drop(&mut self) {
        if self.answered {
            return;
        }
        self.receiver.close();
        let request = match self.receiver.try_recv() {
            Ok(Ok(response)) => response.release(),
            Ok(Err(_)) => None,
            Err(_) => {
                if let Some(op) = self.cancel {
                    let _ = self.commands.send(Command::Cancel(op));
                }
                None
            }
        };
        let Some(request) = request else {
            return;
        };
        let _ = self.commands.send(Command::Fire(request));
    }
}

type Convert<T> = Box<dyn FnOnce(Vec<Result<Response>>) -> Result<T> + Send>;

struct Slot {
    answer: Answer,
    outcome: Option<Result<Response>>,
}

enum State<T> {
    Failed(Error),
    Waiting {
        slots: Vec<Slot>,
        convert: Convert<T>,
    },
    Done,
}

/// A future for a request already sent to the database task.
///
/// The request is sent when the method is called, so requests run in call order even if the
/// future is never polled. Dropping it discards the result: a write still runs, a pending read is
/// cancelled and an iterator it would have opened is closed.
#[must_use = "dropping a request gives up its result and cancels a read that is still waiting"]
pub struct Pending<T> {
    state: State<T>,
}

impl<T> std::fmt::Debug for Pending<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pending").finish_non_exhaustive()
    }
}

impl<T> Pending<T> {
    pub(crate) fn single(
        answer: Answer,
        convert: impl FnOnce(Response) -> Result<T> + Send + 'static,
    ) -> Pending<T> {
        Pending::many(vec![answer], move |mut results| {
            convert(results.pop().ok_or_else(closed)??)
        })
    }

    pub(crate) fn many(
        answers: Vec<Answer>,
        convert: impl FnOnce(Vec<Result<Response>>) -> Result<T> + Send + 'static,
    ) -> Pending<T> {
        let slots = answers
            .into_iter()
            .map(|answer| Slot {
                answer,
                outcome: None,
            })
            .collect();
        Pending {
            state: State::Waiting {
                slots,
                convert: Box::new(convert),
            },
        }
    }

    pub(crate) fn failed(error: Error) -> Pending<T> {
        Pending {
            state: State::Failed(error),
        }
    }
}

impl<T> Future for Pending<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<T>> {
        let State::Waiting { slots, .. } = &mut self.state else {
            return match std::mem::replace(&mut self.state, State::Done) {
                State::Failed(e) => Poll::Ready(Err(e)),
                _ => Poll::Ready(Err(closed())),
            };
        };
        let mut waiting = false;
        for slot in slots {
            if slot.outcome.is_none() {
                match Pin::new(&mut slot.answer).poll(cx) {
                    Poll::Ready(outcome) => slot.outcome = Some(outcome),
                    Poll::Pending => waiting = true,
                }
            }
        }
        if waiting {
            return Poll::Pending;
        }
        let State::Waiting { slots, convert } = std::mem::replace(&mut self.state, State::Done)
        else {
            return Poll::Ready(Err(closed()));
        };
        let outcomes = slots
            .into_iter()
            .map(|slot| slot.outcome.unwrap_or_else(|| Err(closed())))
            .collect();
        Poll::Ready(convert(outcomes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::Reply;
    use leveldb::engine::Request;

    fn unanswered(cancel: Option<OpId>) -> (Answer, Reply, mpsc::UnboundedReceiver<Command>) {
        let (reply, receiver) = oneshot::channel();
        let (commands, submitted) = mpsc::unbounded_channel();
        let answer = Answer {
            receiver,
            commands,
            cancel,
            answered: false,
        };
        (answer, reply, submitted)
    }

    #[test]
    fn a_reply_sent_after_the_answer_is_dropped_comes_back_to_the_task() {
        let (answer, reply, mut submitted) = unanswered(Some(OpId(1)));
        drop(answer);
        assert!(matches!(submitted.try_recv(), Ok(Command::Cancel(OpId(1)))));
        let late = reply.send(Ok(Response::Value(None)));
        assert!(late.is_err(), "the task would think the caller took it");
    }

    #[test]
    fn an_iterator_answered_before_the_drop_is_closed_by_the_answer() {
        let (answer, reply, mut submitted) = unanswered(Some(OpId(2)));
        let iterator = leveldb::engine::IterId(7);
        reply.send(Ok(Response::Iterator(iterator))).unwrap();
        drop(answer);
        assert!(matches!(
            submitted.try_recv(),
            Ok(Command::Fire(Request::CloseIterator(id))) if id == iterator
        ));
        assert!(submitted.try_recv().is_err());
    }
}
