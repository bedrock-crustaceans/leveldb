#![cfg_attr(not(test), deny(clippy::arithmetic_side_effects))]

use crate::engine::io::{IoGate, IoId, IoRequest, IoResult};
use crate::util::error::Result;

use std::collections::VecDeque;

const STEP_ENTRIES: usize = 64;

/// What the caller reports to a [`Repair`] or [`Destroy`].
#[derive(Debug)]
pub enum MaintenanceInput {
    /// The result of the [`MaintenanceOutput::Io`] that carried the same I/O id.
    Completed(IoId, IoResult),
}

/// A message from a [`Repair`] or [`Destroy`], taken with `poll`.
///
/// This enum is exhaustive on purpose: a host has to handle every variant.
#[derive(Debug)]
pub enum MaintenanceOutput {
    /// Asks the caller to carry out a file operation and report it with
    /// [`MaintenanceInput::Completed`]. Outstanding requests may be carried out in any order.
    Io(IoId, IoRequest),
    /// A bounded unit of CPU work was done and more remains. Poll again, yielding to other work
    /// first if needed.
    Working,
    /// The machine is done. Nothing follows.
    Finished(Result<()>),
}

/// A maintenance state machine, [`Repair`] or [`Destroy`], so one loop can drive both.
pub trait Maintenance {
    /// Takes the next message, or `None` if the machine waits for a completion.
    fn poll(&mut self) -> Option<MaintenanceOutput>;

    /// Reports a result. A result for a request that is not outstanding is ignored.
    fn handle(&mut self, input: MaintenanceInput);
}

struct Emitter {
    next: u64,
    out: VecDeque<MaintenanceOutput>,
}

impl Emitter {
    fn new() -> Emitter {
        Emitter {
            next: 0,
            out: VecDeque::new(),
        }
    }

    fn next_id(&mut self) -> IoId {
        let id = IoId(self.next);
        self.next = self.next.saturating_add(1);
        id
    }

    fn issue(&mut self, request: IoRequest) -> IoId {
        let id = self.next_id();
        self.out.push_back(MaintenanceOutput::Io(id, request));
        id
    }

    fn finished(&mut self, result: Result<()>) {
        self.out.push_back(MaintenanceOutput::Finished(result));
    }
}

/// Keeps one request outstanding at a time.
struct SerialIo {
    emit: Emitter,
    gate: IoGate<()>,
}

impl SerialIo {
    fn new() -> SerialIo {
        SerialIo {
            emit: Emitter::new(),
            gate: IoGate::new(1, false),
        }
    }

    fn release(&mut self) {
        let out = &mut self.emit.out;
        self.gate
            .release_with(|id, request, _| out.push_back(MaintenanceOutput::Io(id, request)));
    }

    fn issue(&mut self, request: IoRequest) -> IoId {
        let id = self.emit.next_id();
        self.gate.submit(id, request, ());
        self.release();
        id
    }

    fn finish(&mut self, id: IoId, succeeded: bool) -> bool {
        let known = self.gate.finish(id, succeeded).is_some();
        self.release();
        known
    }

    fn finished(&mut self, result: Result<()>) {
        self.emit.finished(result);
    }
}

mod block_walk;
mod destroy;
mod repair;
mod salvage;

pub use self::destroy::Destroy;
pub use self::repair::Repair;
