use crate::engine::Time;
use crate::engine::core::{Input, OpId, Output, Request, Response};
use crate::engine::io::{FileId, IoDone, IoId, IoRequest, IoResult};
use crate::engine::machine::Engine;
use crate::engine::work::{Job, JobKind, JobReport, JobStep, WorkId};
use crate::engine::write_batch::WriteBatch;
use crate::options::{self, Options};
use crate::util::error::{Error, ErrorKind, Result, err};
use bytes::Bytes;

use std::collections::{HashMap, HashSet, VecDeque};

#[allow(clippy::struct_excessive_bools)]
pub struct MemHost {
    pub files: HashMap<FileId, Vec<u8>>,
    pub locked: bool,
    pub dir_syncs: usize,
    pub fail_dir_syncs: bool,
    pub continues: usize,
    pub fail_appends_to: Option<FileId>,
    pub fail_open_append: Option<fn(&FileId) -> bool>,
    pub fail_appends_matching: Option<fn(&FileId) -> bool>,
    pub vanish_on_read_all: Option<FileId>,
    pub hold: Option<JobKind>,
    pub held: Vec<(WorkId, Job)>,
    pub abandoned: Vec<WorkId>,
    pub slice: u64,
    pub appends: Vec<(FileId, usize)>,
    pub reads: Vec<(FileId, usize)>,
    pub syncs: Vec<FileId>,
    pub sequence: Vec<(FileId, bool)>,
    pub read_alls: Vec<FileId>,
    pub defer: bool,
    pub ticks: bool,
    pub deferred: VecDeque<(IoId, IoRequest)>,
    pub io_after_unlock: Vec<String>,
    pub trace: Vec<String>,
    pub open: HashSet<FileId>,
    pub max_open: usize,
    reading: HashSet<FileId>,
    pub opens: usize,
    pub closes: usize,
    pub ahead_reports: usize,
    pub max_input_ranges: usize,
    unlock_emitted: bool,
}

impl MemHost {
    pub fn new() -> MemHost {
        MemHost {
            files: HashMap::new(),
            locked: false,
            dir_syncs: 0,
            fail_dir_syncs: false,
            continues: 0,
            fail_appends_to: None,
            fail_open_append: None,
            fail_appends_matching: None,
            vanish_on_read_all: None,
            hold: None,
            held: Vec::new(),
            abandoned: Vec::new(),
            slice: u64::MAX,
            appends: Vec::new(),
            reads: Vec::new(),
            syncs: Vec::new(),
            sequence: Vec::new(),
            read_alls: Vec::new(),
            defer: false,
            ticks: true,
            deferred: VecDeque::new(),
            io_after_unlock: Vec::new(),
            trace: Vec::new(),
            open: HashSet::new(),
            max_open: 0,
            reading: HashSet::new(),
            opens: 0,
            closes: 0,
            ahead_reports: 0,
            max_input_ranges: 0,
            unlock_emitted: false,
        }
    }

    fn finish_job(&mut self, engine: &mut Engine, id: WorkId, mut job: Job) {
        loop {
            let step = job.step_entries(self.slice);
            self.max_input_ranges = self.max_input_ranges.max(job.input_ranges());
            match step {
                JobStep::More => {}
                JobStep::Wait => {
                    let report = JobReport::Wait(job);
                    engine.handle(Time::ZERO, Input::Work(id, report));
                    return;
                }
                JobStep::Report(report) => {
                    if matches!(report, JobReport::ReadAhead(_)) {
                        self.ahead_reports += 1;
                    }
                    let done = report.is_done();
                    engine.handle(Time::ZERO, Input::Work(id, report));
                    if done {
                        return;
                    }
                }
            }
        }
    }

    pub fn execute_for_test(&mut self, request: IoRequest) -> IoResult {
        self.execute(request)
    }

    fn open_handle(&mut self, file: FileId, reading: bool) -> IoResult {
        if !self.files.contains_key(&file) {
            return err(ErrorKind::NotFound, format!("{file:?} does not exist"));
        }
        assert!(self.open.insert(file), "{file:?} is opened twice");
        if reading {
            self.reading.insert(file);
        }
        self.opens += 1;
        self.max_open = self.max_open.max(self.reading.len());
        Ok(IoDone::Done)
    }

    fn close_handle(&mut self, file: FileId) -> IoResult {
        if !self.open.remove(&file) {
            return err(ErrorKind::Internal, format!("{file:?} has no handle"));
        }
        self.reading.remove(&file);
        self.closes += 1;
        Ok(IoDone::Done)
    }

    fn read_handle(&mut self, file: FileId, offset: u64, len: usize) -> IoResult {
        let Some(data) = self.files.get(&file) else {
            return err(ErrorKind::NotFound, format!("{file:?} does not exist"));
        };
        assert!(
            self.open.contains(&file),
            "{file:?} is read without a handle"
        );
        self.reads.push((file, len));
        let start = usize::try_from(offset)
            .unwrap_or(usize::MAX)
            .min(data.len());
        let end = start.saturating_add(len).min(data.len());
        Ok(IoDone::Data(Bytes::copy_from_slice(&data[start..end])))
    }

    fn execute(&mut self, request: IoRequest) -> IoResult {
        match request {
            IoRequest::Lock => {
                if self.locked {
                    err(ErrorKind::Locked, "the database is locked")
                } else {
                    self.locked = true;
                    self.open.clear();
                    self.reading.clear();
                    Ok(IoDone::Done)
                }
            }
            IoRequest::Unlock => {
                assert!(
                    self.open.is_empty(),
                    "handles open at unlock: {:?}",
                    self.open
                );
                self.locked = false;
                Ok(IoDone::Done)
            }
            IoRequest::Open(file) => self.open_handle(file, true),
            IoRequest::OpenAppend(file) if self.fail_open_append.is_some_and(|f| f(&file)) => {
                err(ErrorKind::PermissionDenied, "the file is read-only")
            }
            IoRequest::OpenAppend(file) => self.open_handle(file, false),
            IoRequest::Close(file) => self.close_handle(file),
            IoRequest::List => Ok(IoDone::Listing(self.files.keys().copied().collect())),
            IoRequest::ReadAll(file) => {
                self.read_alls.push(file);
                if self.vanish_on_read_all == Some(file) {
                    return err(ErrorKind::NotFound, format!("{file:?} does not exist"));
                }
                match self.files.get(&file) {
                    Some(data) => Ok(IoDone::Data(Bytes::copy_from_slice(data))),
                    None => err(ErrorKind::NotFound, format!("{file:?} does not exist")),
                }
            }
            IoRequest::Read { file, offset, len } => self.read_handle(file, offset, len),
            IoRequest::Create(file) => {
                assert!(self.open.insert(file), "{file:?} is opened twice");
                self.opens += 1;
                self.files.insert(file, Vec::new());
                Ok(IoDone::Done)
            }
            IoRequest::Append(file, data) => {
                if self.fail_appends_to == Some(file)
                    || self
                        .fail_appends_matching
                        .is_some_and(|matches| matches(&file))
                {
                    return Err(Error::new(ErrorKind::Io, "injected append failure"));
                }
                if !self.open.contains(&file) {
                    return err(ErrorKind::Internal, format!("{file:?} has no handle"));
                }
                match self.files.get_mut(&file) {
                    Some(contents) => {
                        self.appends.push((file, data.len()));
                        self.sequence.push((file, false));
                        contents.extend_from_slice(&data);
                        Ok(IoDone::Appended(data))
                    }
                    None => err(ErrorKind::NotFound, format!("{file:?} does not exist")),
                }
            }
            IoRequest::Sync(file) => {
                if !self.open.contains(&file) {
                    return err(ErrorKind::Internal, format!("{file:?} has no handle"));
                }
                self.syncs.push(file);
                self.sequence.push((file, true));
                if self.files.contains_key(&file) {
                    Ok(IoDone::Done)
                } else {
                    err(ErrorKind::NotFound, format!("{file:?} does not exist"))
                }
            }
            IoRequest::Rename { from, to } => {
                assert!(
                    !self.open.contains(&from) && !self.open.contains(&to),
                    "{from:?} or {to:?} is renamed while open"
                );
                match self.files.remove(&from) {
                    Some(data) => {
                        self.files.insert(to, data);
                        Ok(IoDone::Done)
                    }
                    None => err(ErrorKind::NotFound, format!("{from:?} does not exist")),
                }
            }
            IoRequest::Archive(file) | IoRequest::Remove(file) => {
                assert!(!self.open.contains(&file), "{file:?} is removed while open");
                self.remove_file(file)
            }
            IoRequest::SyncDir => {
                self.dir_syncs += 1;
                if self.fail_dir_syncs {
                    return err(ErrorKind::Io, "the directory sync failed");
                }
                Ok(IoDone::Done)
            }
        }
    }

    fn remove_file(&mut self, file: FileId) -> IoResult {
        match self.files.remove(&file) {
            Some(_) => Ok(IoDone::Done),
            None => err(ErrorKind::NotFound, format!("{file:?} does not exist")),
        }
    }

    pub fn run(&mut self, engine: &mut Engine) -> Vec<Output> {
        let mut finished = Vec::new();
        loop {
            let Some(output) = engine.poll() else {
                match engine.deadline().filter(|_| self.ticks) {
                    Some(at) => {
                        engine.handle(at, Input::Tick);
                        continue;
                    }
                    None => break,
                }
            };
            match output {
                Output::Io(id, request, _) => {
                    self.note_emitted(id, &request);
                    for (_, outstanding) in &self.deferred {
                        assert!(
                            !crate::engine::io::requests_conflict(outstanding, &request),
                            "{request:?} is emitted while {outstanding:?} is outstanding"
                        );
                    }
                    if self.defer {
                        self.deferred.push_back((id, request));
                    } else {
                        let result = self.execute(request);
                        engine.handle(Time::ZERO, Input::Completed(id, result));
                    }
                }
                Output::Continue => {
                    self.continues += 1;
                    engine.handle(Time::ZERO, Input::Continue);
                }
                Output::Abandon(id) => {
                    self.held.retain(|(held, _)| *held != id);
                    self.abandoned.push(id);
                }
                Output::Work(id, job) if self.hold == Some(job.kind()) => self.held.push((id, job)),
                Output::Work(id, job) => self.finish_job(engine, id, job),
                other => finished.push(other),
            }
        }
        finished
    }

    fn note_emitted(&mut self, id: IoId, request: &IoRequest) {
        self.trace.push(format!("{id:?} {request:?}"));
        match request {
            IoRequest::Lock => self.unlock_emitted = false,
            IoRequest::Unlock => self.unlock_emitted = true,
            other if self.unlock_emitted => self.io_after_unlock.push(format!("{other:?}")),
            _ => {}
        }
    }

    pub fn complete_deferred(&mut self, engine: &mut Engine, index: usize) -> Vec<Output> {
        let (id, request) = self.deferred.remove(index).expect("an I/O is deferred");
        let result = self.execute(request);
        engine.handle(Time::ZERO, Input::Completed(id, result));
        self.run(engine)
    }

    pub fn complete_all_deferred(&mut self, engine: &mut Engine) -> Vec<Output> {
        let mut finished = Vec::new();
        while !self.deferred.is_empty() {
            finished.extend(self.complete_deferred(engine, 0));
        }
        finished
    }

    pub fn release_jobs(&mut self, engine: &mut Engine) -> Vec<Output> {
        let mut finished = Vec::new();
        while !self.held.is_empty() {
            for (id, job) in std::mem::take(&mut self.held) {
                self.finish_job(engine, id, job);
            }
            finished.extend(self.run(engine));
        }
        finished
    }
}

pub fn opts() -> Options {
    let mut opt = options::for_test();
    opt.create_if_missing = true;
    opt
}

pub fn open(host: &mut MemHost, opt: Options) -> Engine {
    let mut engine = Engine::open(opt, Time::ZERO).unwrap();
    let outputs = host.run(&mut engine);
    assert!(
        matches!(outputs.first(), Some(Output::Ready(Ok(())))),
        "open failed"
    );
    engine
}

pub fn call(
    host: &mut MemHost,
    engine: &mut Engine,
    id: u64,
    request: Request,
) -> Result<Response> {
    engine.handle(Time::ZERO, Input::Request(OpId(id), request));
    let outputs = host.run(engine);
    outputs
        .into_iter()
        .find_map(|output| match output {
            Output::Done(op, result) if op == OpId(id) => Some(result),
            _ => None,
        })
        .expect("the request completed")
}

pub fn put(key: &[u8], value: &[u8]) -> Request {
    let mut batch = WriteBatch::new();
    batch.put(key, value);
    Request::Write { batch, sync: true }
}

pub fn get(key: &[u8]) -> Request {
    Request::Get {
        key: key.to_vec(),
        snapshot: None,
        options: crate::ReadOptions::default(),
    }
}
