use crate::Mem;
use leveldb::cursor::{Bounds, Entry, Scan, ScanInput, Scanned};
use leveldb::engine::{
    Engine, Input, IoId, IoRequest, OpId, Output, Request, Response, Snapshot, Time,
};
use leveldb::maintenance::{Destroy, Maintenance, MaintenanceInput, MaintenanceOutput, Repair};
use leveldb::{Options, ReadOptions, Result, WriteBatch};
use std::collections::HashMap;
use std::sync::OnceLock;
use std::time::Instant;

const TICK_BUDGET: usize = 100_000;

pub fn clock() -> Time {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    Time::from_duration(EPOCH.get_or_init(Instant::now).elapsed())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Order {
    Forward,
    Reverse,
}

pub struct Host {
    pub mem: Mem,
    pub engine: Engine,
    pub order: Order,
    pub log: Vec<String>,
    pub ready: Option<Result<()>>,
    pub widest: usize,
    next_op: u64,
    answers: HashMap<OpId, Result<Response>>,
    answered: Vec<OpId>,
}

impl Host {
    pub fn try_start(mem: Mem, options: Options, order: Order) -> Result<Host> {
        let mut host = Host {
            mem,
            engine: Engine::open(options, clock())?,
            order,
            log: Vec::new(),
            ready: None,
            widest: 0,
            next_op: 0,
            answers: HashMap::new(),
            answered: Vec::new(),
        };
        host.pump();
        Ok(host)
    }

    pub fn start(mem: Mem, options: Options, order: Order) -> Host {
        Host::try_start(mem, options, order).unwrap()
    }

    pub fn open(mem: Mem, options: Options, order: Order) -> Host {
        let host = Host::start(mem, options, order);
        match &host.ready {
            Some(Ok(())) => host,
            other => panic!("the open did not succeed: {other:?}"),
        }
    }

    pub fn pump(&mut self) {
        let mut ticks = 0usize;
        loop {
            let mut batch: Vec<(IoId, IoRequest)> = Vec::new();
            loop {
                let Some(output) = self.engine.poll() else {
                    match self.engine.deadline() {
                        Some(at) => {
                            ticks += 1;
                            assert!(ticks < TICK_BUDGET, "tick budget exceeded");
                            self.engine.handle(at.max(clock()), Input::Tick);
                            continue;
                        }
                        None => break,
                    }
                };
                match output {
                    Output::Io(id, request, _) => batch.push((id, request)),
                    Output::Ready(result) => self.ready = Some(result),
                    Output::Done(op, result) => {
                        self.answered.push(op);
                        self.answers.insert(op, result);
                    }
                    Output::Abandon(_) => {}
                    Output::Continue => self.engine.handle(clock(), Input::Continue),
                    Output::Work(id, job) => {
                        self.engine.handle(clock(), Input::Work(id, job.run()));
                    }
                }
            }
            if batch.is_empty() {
                return;
            }
            self.widest = self.widest.max(batch.len());
            if self.order == Order::Reverse {
                batch.reverse();
            }
            for (id, request) in batch {
                self.log.push(format!("{request:?}"));
                let result = self.mem.execute(request);
                self.engine.handle(clock(), Input::Completed(id, result));
            }
        }
    }

    pub fn submit(&mut self, request: Request) -> OpId {
        let op = OpId(self.next_op);
        self.next_op += 1;
        self.engine.handle(clock(), Input::Request(op, request));
        op
    }

    pub fn answer(&mut self, op: OpId) -> Option<Result<Response>> {
        self.answers.remove(&op)
    }

    pub fn answer_order(&self) -> &[OpId] {
        &self.answered
    }

    pub fn try_call(&mut self, request: Request) -> Option<Result<Response>> {
        let op = self.submit(request);
        self.pump();
        self.answer(op)
    }

    pub fn call(&mut self, request: Request) -> Result<Response> {
        self.try_call(request).expect("the request was answered")
    }

    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        let mut batch = WriteBatch::new();
        batch.put(key, value);
        self.call(Request::Write { batch, sync: true }).map(|_| ())
    }

    pub fn get(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        match self.call(Request::get(key, None, ReadOptions::default())) {
            Ok(Response::Value(value)) => value,
            other => panic!("{other:?}"),
        }
    }

    pub fn flush(&mut self) {
        self.call(Request::Flush).unwrap();
    }

    pub fn close(&mut self, flush: bool) -> Result<Response> {
        self.call(Request::Close { flush })
    }
}

pub fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

pub fn value(i: usize) -> Vec<u8> {
    format!("value-{i}").into_bytes()
}

pub struct Run {
    pub finished: Option<Result<()>>,
    pub working: usize,
    pub widest: usize,
    pub log: Vec<String>,
}

fn drive_reversed(
    mem: &mut Mem,
    mut poll: impl FnMut() -> Option<MaintenanceOutput>,
    mut handle: impl FnMut(MaintenanceInput),
) -> Run {
    let mut run = Run {
        finished: None,
        working: 0,
        widest: 0,
        log: Vec::new(),
    };
    while run.finished.is_none() {
        let mut batch: Vec<(IoId, IoRequest)> = Vec::new();
        while let Some(output) = poll() {
            match output {
                MaintenanceOutput::Io(id, request) => {
                    run.log.push(format!("{request:?}"));
                    batch.push((id, request));
                }
                MaintenanceOutput::Working => run.working += 1,
                MaintenanceOutput::Finished(result) => {
                    run.finished = Some(result);
                    break;
                }
            }
        }
        run.widest = run.widest.max(batch.len());
        assert!(
            run.finished.is_some() || !batch.is_empty(),
            "the machine stalled"
        );
        for (id, request) in batch.into_iter().rev() {
            handle(MaintenanceInput::Completed(id, mem.execute(request)));
        }
    }
    run
}

pub fn run_repair(mem: &mut Mem, options: Options) -> Run {
    let machine = std::cell::RefCell::new(Repair::new(options).unwrap());
    drive_reversed(
        mem,
        || machine.borrow_mut().poll(),
        |input| machine.borrow_mut().handle(input),
    )
}

pub fn crash_repair(mem: &mut Mem, options: Options, after: usize) -> bool {
    crash(mem, Repair::new(options).unwrap(), after)
}

pub fn crash_destroy(mem: &mut Mem, after: usize) -> bool {
    crash(mem, Destroy::new(), after)
}

fn crash(mem: &mut Mem, mut machine: impl Maintenance, after: usize) -> bool {
    let mut done = 0;
    loop {
        match machine.poll().expect("the machine stalled") {
            MaintenanceOutput::Io(id, request) => {
                if done == after {
                    return true;
                }
                done += 1;
                machine.handle(MaintenanceInput::Completed(id, mem.execute(request)));
            }
            MaintenanceOutput::Working => {}
            MaintenanceOutput::Finished(result) => {
                result.unwrap();
                return false;
            }
        }
    }
}

pub fn run_destroy(mem: &mut Mem) -> Run {
    let machine = std::cell::RefCell::new(Destroy::new());
    drive_reversed(
        mem,
        || machine.borrow_mut().poll(),
        |input| machine.borrow_mut().handle(input),
    )
}

pub fn scan(
    host: &mut Host,
    bounds: &Bounds,
    snapshot: Option<Snapshot>,
    reverse: bool,
) -> Result<Vec<Entry>> {
    let mut scan = Scan::new(bounds.clone());
    if reverse {
        scan = scan.rev();
    }
    if let Some(snapshot) = snapshot {
        scan = scan.at(snapshot);
    }
    let mut entries = Vec::new();
    let mut input = ScanInput::Next;
    let outcome = loop {
        match scan.poll(std::mem::replace(&mut input, ScanInput::Next)) {
            Scanned::Send(request) => input = ScanInput::Answer(host.call(request)),
            Scanned::Item(entry) => entries.push(entry),
            Scanned::Failed(e) => break Err(e),
            Scanned::End => break Ok(()),
        }
    };
    if let Some(close) = scan.close_request() {
        host.call(close)?;
    }
    outcome.map(|()| entries)
}

pub fn keys(entries: &[Entry]) -> Vec<String> {
    entries
        .iter()
        .map(|(key, _)| String::from_utf8(key.to_vec()).unwrap())
        .collect()
}
