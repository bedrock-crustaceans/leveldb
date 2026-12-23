use crate::engine::Time;
use crate::engine::io::{IoGate, IoId, IoRequest};
use crate::engine::protocol::{IterId, OpId, Output, Response};
use crate::engine::work::WorkId;
use crate::util::error::Result;
use crate::util::types::FileNum;

use std::collections::VecDeque;

#[derive(Debug)]
pub(super) enum Cont {
    Iter(IterId, OpId),
    Backlog,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Waiting {
    Open,
    Write,
    Flush,
    Manifest,
    TableOpen(FileNum),
    TableRead(FileNum),
    BlockRead(FileNum, u64),
    Close(OpId),
    WorkRead(WorkId, FileNum, u64),
    CompactWrite,
    Cleanup,
    Obsolete,
    Ignore,
}

pub(super) struct Outbox {
    pub(super) clock: Time,
    pub(super) out: VecDeque<Output>,
    next_io: u64,
    next_work: u64,
    pub(super) gate: IoGate<Waiting>,
    conts: VecDeque<Cont>,
    continuing: bool,
}

impl Outbox {
    pub(super) fn new(clock: Time, gate: IoGate<Waiting>) -> Outbox {
        Outbox {
            clock,
            out: VecDeque::new(),
            next_io: 0,
            next_work: 0,
            gate,
            conts: VecDeque::new(),
            continuing: false,
        }
    }

    pub(super) fn now(&self) -> Time {
        self.clock
    }

    pub(super) fn defer(&mut self, cont: Cont) {
        self.conts.push_back(cont);
        self.ask_continue();
    }

    pub(super) fn ask_continue(&mut self) {
        if !self.continuing && !self.conts.is_empty() {
            self.continuing = true;
            self.out.push_back(Output::Continue);
        }
    }

    pub(super) fn next_cont(&mut self) -> Option<Cont> {
        if !std::mem::take(&mut self.continuing) {
            return None;
        }
        self.conts.pop_front()
    }

    pub(super) fn drop_conts(&mut self) {
        self.conts.clear();
    }

    pub(super) fn respond(&mut self, op: OpId, result: Result<Response>) {
        self.out.push_back(Output::Done(op, result));
    }

    pub(super) fn next_work_id(&mut self) -> WorkId {
        let id = WorkId(self.next_work);
        self.next_work += 1;
        id
    }

    pub(super) fn issue(&mut self, waiting: Waiting, request: IoRequest) {
        let id = IoId(self.next_io);
        self.next_io += 1;
        self.gate.issue(id, request, waiting, &mut self.out);
    }

    pub(super) fn close_open_handles(&mut self) {
        for file in self.gate.open_handles() {
            self.issue(Waiting::Ignore, IoRequest::Close(file));
        }
    }

    pub(super) fn finish_io(&mut self, id: IoId, succeeded: bool) -> Option<Waiting> {
        self.gate.finish(id, succeeded)
    }

    pub(super) fn release_io(&mut self) {
        self.gate.release(&mut self.out);
    }
}
