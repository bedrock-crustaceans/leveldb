use crate::engine::protocol::{OpId, Request};

use rustc_hash::FxHashSet;
use std::collections::VecDeque;

pub(super) struct Parked {
    pub(super) op: OpId,
    pub(super) request: Request,
    pub(super) after: u64,
}

#[derive(Default)]
pub(super) struct ParkedQueue {
    queue: VecDeque<Parked>,
    ops: FxHashSet<OpId>,
}

impl ParkedQueue {
    pub(super) fn push(&mut self, parked: Parked) {
        self.ops.insert(parked.op);
        self.queue.push_back(parked);
    }

    pub(super) fn front(&self) -> Option<&Parked> {
        self.queue.front()
    }

    pub(super) fn pop(&mut self) -> Option<Parked> {
        let parked = self.queue.pop_front()?;
        self.ops.remove(&parked.op);
        Some(parked)
    }

    pub(super) fn remove(&mut self, op: OpId) -> bool {
        if !self.ops.remove(&op) {
            return false;
        }
        self.queue.retain(|parked| parked.op != op);
        true
    }

    pub(super) fn contains(&self, op: OpId) -> bool {
        self.ops.contains(&op)
    }

    pub(super) fn take(&mut self) -> VecDeque<Parked> {
        self.ops.clear();
        std::mem::take(&mut self.queue)
    }
}
