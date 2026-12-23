use crate::engine::close::closed_status;
use crate::engine::core::{OpId, Request, Response};
use crate::engine::machine::{Engine, State};
use crate::engine::outbox::Cont;
use crate::util::error::{Error, ErrorKind};

const MAX_BACKLOG: usize = 1 << 16;
const BACKLOG_SLICE: usize = 64;

impl Engine {
    pub(super) fn queue_backlog(&mut self, op: OpId, request: Request) {
        if let Request::Cancel(target) = request {
            self.cancel_backlogged(target);
            match &mut self.state {
                State::Ready(core) => core.serve(&mut self.ox, op, Request::Cancel(target)),
                _ => self.ox.respond(op, Ok(Response::Cancelled)),
            }
            return;
        }
        let uncounted = matches!(
            request,
            Request::Close { .. }
                | Request::CloseIterator(_)
                | Request::ReleaseSnapshot(_)
                | Request::Write { .. }
        );
        if !uncounted && self.backlog.len() >= MAX_BACKLOG {
            let busy = Error::new(ErrorKind::Busy, "too many requests are queued");
            self.ox.respond(op, Err(busy));
            return;
        }
        if let Request::Write { batch, .. } = &request {
            if self.backlog_full() {
                let busy = Error::new(ErrorKind::Busy, "too many writes are queued");
                self.ox.respond(op, Err(busy));
                return;
            }
            self.backlog_bytes += batch.approximate_size();
        }
        self.backlog.push(op, request);
    }

    pub(super) fn backlog_full(&self) -> bool {
        self.backlog_bytes > self.opt.max_queued_write_bytes
    }

    fn cancel_backlogged(&mut self, target: OpId) {
        if !self
            .backlog
            .get(target)
            .is_some_and(Request::is_cancellable)
        {
            return;
        }
        if self.backlog.remove(target).is_some() {
            let cancelled = Error::new(ErrorKind::Cancelled, "the operation was cancelled");
            self.ox.respond(target, Err(cancelled));
        }
    }

    pub(super) fn fail_stranded_backlog(&mut self) {
        if self.backlog.is_empty() {
            return;
        }
        let e = match &self.state {
            State::Failed(e) => e.clone(),
            State::Closed => closed_status(),
            State::Opening(_) | State::Ready(_) => return,
        };
        self.fail_backlog(&e);
    }

    pub(super) fn serve_backlog(&mut self) {
        let State::Ready(core) = &mut self.state else {
            return;
        };
        for _ in 0..BACKLOG_SLICE {
            let Some((op, request)) = self.backlog.pop() else {
                return;
            };
            if let Request::Write { batch, .. } = &request {
                self.backlog_bytes = self.backlog_bytes.saturating_sub(batch.approximate_size());
            }
            core.serve(&mut self.ox, op, request);
            if core.closing.is_some() {
                self.fail_backlog(&closed_status());
                return;
            }
        }
        if !self.backlog.is_empty() {
            self.ox.defer(Cont::Backlog);
        }
    }

    pub(super) fn fail_backlog(&mut self, e: &Error) {
        self.backlog_bytes = 0;
        for (op, _) in self.backlog.take() {
            self.ox.respond(op, Err(e.clone()));
        }
    }
}
