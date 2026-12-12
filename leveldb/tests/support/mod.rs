#![allow(dead_code)]

use bytes::Bytes;
use leveldb::cursor::{Bounds, Entry, IterReply, Scan, ScanInput, Scanned};
use leveldb::engine::{
    Engine, FileId, FromResponse, Input, IoDone, IoId, IoRequest, IoResult, IterId, OpId, Output,
    Request, Response, Snapshot, Time,
};
use leveldb::maintenance::{Destroy, Maintenance, MaintenanceInput, MaintenanceOutput, Repair};
use leveldb::{Error, ErrorKind, Options, ReadOptions, Result, WriteBatch};
use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;
use std::time::Instant;

pub mod power_loss;

pub fn clock() -> Time {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    Time::from_duration(EPOCH.get_or_init(Instant::now).elapsed())
}

#[derive(Clone, Debug, Default)]
pub struct Mem {
    files: HashMap<FileId, Vec<u8>>,
    lost: Vec<(FileId, Vec<u8>)>,
    open: HashSet<FileId>,
    locked: bool,
}

fn missing(file: FileId) -> Error {
    Error::new(ErrorKind::NotFound, &format!("{file:?} does not exist"))
}

fn unheld(file: FileId) -> Error {
    Error::new(ErrorKind::Internal, &format!("{file:?} has no handle"))
}

impl Mem {
    pub fn new() -> Mem {
        Mem::default()
    }

    pub fn from_files(files: HashMap<FileId, Vec<u8>>) -> Mem {
        Mem {
            files,
            ..Mem::default()
        }
    }

    pub fn files(&self) -> &HashMap<FileId, Vec<u8>> {
        &self.files
    }

    pub fn read_file(&self, file: FileId) -> Option<&Vec<u8>> {
        self.files.get(&file)
    }

    pub fn remove_file(&mut self, file: FileId) {
        self.files.remove(&file);
    }

    pub fn archived(&self) -> &[(FileId, Vec<u8>)] {
        &self.lost
    }

    pub fn unlocked(&self) -> Mem {
        let mut copy = self.clone();
        copy.locked = false;
        copy.open.clear();
        copy
    }

    pub fn execute(&mut self, request: IoRequest) -> IoResult {
        match request {
            IoRequest::Lock => {
                if self.locked {
                    return Err(Error::new(ErrorKind::Locked, "the database is locked"));
                }
                self.locked = true;
                Ok(IoDone::Done)
            }
            IoRequest::Unlock => {
                assert!(self.open.is_empty(), "handles open at unlock");
                self.locked = false;
                Ok(IoDone::Done)
            }
            IoRequest::List => Ok(IoDone::Listing(self.files.keys().copied().collect())),
            IoRequest::Open(file) | IoRequest::OpenAppend(file) => {
                if !self.files.contains_key(&file) {
                    return Err(missing(file));
                }
                assert!(self.open.insert(file), "{file:?} is opened twice");
                Ok(IoDone::Done)
            }
            IoRequest::Close(file) => {
                if self.open.remove(&file) {
                    Ok(IoDone::Done)
                } else {
                    Err(unheld(file))
                }
            }
            IoRequest::ReadAll(file) => self
                .files
                .get(&file)
                .map(|data| IoDone::Data(Bytes::copy_from_slice(data)))
                .ok_or_else(|| missing(file)),
            IoRequest::Read { file, offset, len } => {
                if !self.open.contains(&file) {
                    return Err(unheld(file));
                }
                let data = self.files.get(&file).ok_or_else(|| missing(file))?;
                let start = usize::try_from(offset)
                    .unwrap_or(usize::MAX)
                    .min(data.len());
                let end = start.saturating_add(len).min(data.len());
                Ok(IoDone::Data(Bytes::copy_from_slice(&data[start..end])))
            }
            IoRequest::Create(file) => {
                assert!(self.open.insert(file), "{file:?} is opened twice");
                self.files.insert(file, Vec::new());
                Ok(IoDone::Done)
            }
            IoRequest::Append(file, data) => {
                if !self.open.contains(&file) {
                    return Err(unheld(file));
                }
                self.files
                    .get_mut(&file)
                    .ok_or_else(|| missing(file))?
                    .extend_from_slice(&data);
                Ok(IoDone::Done)
            }
            IoRequest::Sync(file) => {
                if !self.open.contains(&file) {
                    return Err(unheld(file));
                }
                if self.files.contains_key(&file) {
                    Ok(IoDone::Done)
                } else {
                    Err(missing(file))
                }
            }
            IoRequest::Rename { from, to } => {
                assert!(
                    !self.open.contains(&from) && !self.open.contains(&to),
                    "{from:?} or {to:?} is renamed while open"
                );
                let data = self.files.remove(&from).ok_or_else(|| missing(from))?;
                self.files.insert(to, data);
                Ok(IoDone::Done)
            }
            IoRequest::Remove(file) => {
                assert!(!self.open.contains(&file), "{file:?} is removed while open");
                self.files.remove(&file).ok_or_else(|| missing(file))?;
                Ok(IoDone::Done)
            }
            IoRequest::Archive(file) => {
                assert!(
                    !self.open.contains(&file),
                    "{file:?} is archived while open"
                );
                let data = self.files.remove(&file).ok_or_else(|| missing(file))?;
                self.lost.push((file, data));
                Ok(IoDone::Done)
            }
            IoRequest::SyncDir => Ok(IoDone::Done),
        }
    }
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
    pub fn start(mem: Mem, options: Options, order: Order) -> Host {
        let mut host = Host {
            mem,
            engine: Engine::open(options, clock()).unwrap(),
            order,
            log: Vec::new(),
            ready: None,
            widest: 0,
            next_op: 0,
            answers: HashMap::new(),
            answered: Vec::new(),
        };
        host.pump();
        host
    }

    pub fn open(mem: Mem, options: Options, order: Order) -> Host {
        let host = Host::start(mem, options, order);
        match &host.ready {
            Some(Ok(())) => host,
            other => panic!("the open did not succeed: {other:?}"),
        }
    }

    pub fn pump(&mut self) {
        loop {
            let mut batch: Vec<(IoId, IoRequest)> = Vec::new();
            loop {
                let Some(output) = self.engine.poll() else {
                    match self.engine.deadline() {
                        Some(at) => {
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

    pub fn call(&mut self, request: Request) -> Result<Response> {
        let op = self.submit(request);
        self.pump();
        self.answer(op).expect("the request was answered")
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
    let mut id = None;
    let mut entries = Vec::new();
    let mut input = ScanInput::Next;
    loop {
        match scan.poll(std::mem::replace(&mut input, ScanInput::Next)) {
            Scanned::Open(request) => match host.call(request).and_then(IterId::from_response) {
                Ok(opened) => {
                    id = Some(opened);
                    input = ScanInput::Opened;
                }
                Err(e) => input = ScanInput::Reply(Err(e)),
            },
            Scanned::Send(step) => {
                input = ScanInput::Reply(
                    host.call(Request::step(id.unwrap(), step))
                        .and_then(IterReply::from_response),
                );
            }
            Scanned::Item(entry) => entries.push(entry),
            Scanned::Failed(e) => return Err(e),
            Scanned::End => break,
        }
    }
    let id = id.unwrap();
    host.call(Request::CloseIterator(id))?;
    Ok(entries)
}

pub fn keys(entries: &[Entry]) -> Vec<String> {
    entries
        .iter()
        .map(|(key, _)| String::from_utf8(key.to_vec()).unwrap())
        .collect()
}
