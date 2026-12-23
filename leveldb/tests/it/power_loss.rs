use leveldb::engine::{
    Engine, FileId, Input, IoRequest, IoResult, OpId, Output, Request, Response,
};
use leveldb::{Options, WriteBatch};
use leveldb_test_utils::{Host, Mem, Order, clock};
use std::collections::{HashMap, HashSet};

pub struct Disk {
    pub mem: Mem,
    dir_model: bool,
    synced: HashMap<FileId, usize>,
    durable: HashSet<FileId>,
    ghost: HashMap<FileId, Vec<u8>>,
}

impl Disk {
    pub fn new(dir_model: bool) -> Disk {
        Disk {
            mem: Mem::new(),
            dir_model,
            synced: HashMap::new(),
            durable: HashSet::new(),
            ghost: HashMap::new(),
        }
    }
    pub fn dir_sync(&mut self) {
        for f in self.mem.files.keys() {
            self.durable.insert(*f);
        }
        self.durable.retain(|f| self.mem.files.contains_key(f));
        self.ghost.clear();
    }
    pub fn execute(&mut self, request: IoRequest) -> IoResult {
        match &request {
            IoRequest::Create(f) => {
                let f = *f;
                let r = self.mem.execute(request);
                self.synced.insert(f, 0);
                if !self.dir_model {
                    self.durable.insert(f);
                }
                r
            }
            IoRequest::Sync(f) => {
                let f = *f;
                let len = self.mem.files.get(&f).map_or(0, Vec::len);
                let r = self.mem.execute(request);
                self.synced.insert(f, len);
                r
            }
            IoRequest::Rename { from, to } => {
                let (from, to) = (*from, *to);
                if self.dir_model {
                    for f in [from, to] {
                        if self.durable.contains(&f) && !self.ghost.contains_key(&f) {
                            let synced = self.synced.get(&f).copied().unwrap_or(0);
                            let data = self.mem.files.get(&f).cloned().unwrap_or_default();
                            self.ghost
                                .insert(f, data[..synced.min(data.len())].to_vec());
                        }
                    }
                }
                let r = self.mem.execute(request);
                let s = self.synced.remove(&from).unwrap_or(0);
                self.synced.insert(to, s);
                if !self.dir_model {
                    self.durable.remove(&from);
                    self.durable.insert(to);
                }
                r
            }
            IoRequest::SyncDir => {
                self.dir_sync();
                self.mem.execute(request)
            }
            IoRequest::Remove(f) | IoRequest::Archive(f) => {
                let f = *f;
                if self.dir_model && self.durable.contains(&f) {
                    let s = self.synced.get(&f).copied().unwrap_or(0);
                    let data = self.mem.files.get(&f).cloned().unwrap_or_default();
                    self.ghost.insert(f, data[..s.min(data.len())].to_vec());
                }
                let r = self.mem.execute(request);
                if !self.dir_model {
                    self.durable.remove(&f);
                }
                self.synced.remove(&f);
                r
            }
            _ => self.mem.execute(request),
        }
    }
    pub fn crash_image(&self) -> Mem {
        let mut files = HashMap::new();
        for (f, data) in &self.mem.files {
            if !self.durable.contains(f) {
                continue;
            }
            let s = self.synced.get(f).copied().unwrap_or(0);
            files.insert(*f, data[..s.min(data.len())].to_vec());
        }
        for (f, data) in &self.ghost {
            files.insert(*f, data.clone());
        }

        Mem::from_files(files)
    }
}

pub struct Run {
    pub engine: Engine,
    pub disk: Disk,
    pub held: Vec<(leveldb::engine::WorkId, leveldb::engine::Job)>,
    pub hold_work: bool,
    pub answers: HashMap<OpId, leveldb::Result<Response>>,
    next: u64,
}

impl Run {
    pub fn new(dir_model: bool) -> Run {
        let options = Options::default().create_if_missing(true);
        Run::on(Disk::new(dir_model), options)
    }
    pub fn on(disk: Disk, options: Options) -> Run {
        let mut r = Run {
            engine: Engine::open(options, clock()).unwrap(),
            disk,
            held: Vec::new(),
            hold_work: false,
            answers: HashMap::new(),
            next: 0,
        };
        r.pump();
        r
    }
    pub fn pump(&mut self) {
        loop {
            let Some(out) = self.engine.poll() else {
                match self.engine.deadline() {
                    Some(at) => {
                        self.engine.handle(at.max(clock()), Input::Tick);
                        continue;
                    }
                    None => return,
                }
            };
            match out {
                Output::Io(id, req, _) => {
                    let res = self.disk.execute(req);
                    self.engine.handle(clock(), Input::Completed(id, res));
                }
                Output::Work(id, job) => {
                    if self.hold_work {
                        self.held.push((id, job));
                    } else {
                        self.engine.handle(clock(), Input::Work(id, job.run()));
                    }
                }
                Output::Done(op, r) => {
                    self.answers.insert(op, r);
                }
                Output::Ready(r) => r.unwrap(),
                Output::Abandon(_) => {}
                Output::Continue => self.engine.handle(clock(), Input::Continue),
            }
        }
    }
    pub fn call(&mut self, req: Request) -> Option<leveldb::Result<Response>> {
        let op = OpId(self.next);
        self.next += 1;
        self.engine.handle(clock(), Input::Request(op, req));
        self.pump();
        self.answers.remove(&op)
    }
    pub fn put(&mut self, k: &[u8], v: &[u8], sync: bool) -> leveldb::Result<Response> {
        let mut b = WriteBatch::new();
        b.put(k, v);
        self.call(Request::Write { batch: b, sync })
            .expect("answered")
    }
}

pub fn reopen(image: Mem) -> Result<Host, String> {
    let opt = Options::default();
    let host = Host::start(image, opt, Order::Forward);
    match &host.ready {
        Some(Ok(())) => Ok(host),
        other => Err(format!("{other:?}")),
    }
}

#[test]
fn regression_dur2_sync_write_after_log_switch_covers_earlier_unsynced_writes() {
    let mut run = Run::new(false);
    run.put(b"a", b"1", false).unwrap();
    run.hold_work = true;
    let _ = run.call(Request::Flush);
    assert!(!run.held.is_empty(), "flush job is held");
    run.put(b"b", b"2", true).unwrap();
    let mut host = reopen(run.disk.crash_image()).expect("reopens");
    assert_eq!(host.get(b"b"), Some(b"2".to_vec()));
    assert_eq!(
        host.get(b"a"),
        Some(b"1".to_vec()),
        "a synced write must not survive while an earlier write is lost"
    );
}

#[test]
fn a_sync_write_after_a_log_switch_covers_the_unsynced_writes_of_a_reused_log() {
    let options = Options::default().create_if_missing(true).reuse_logs(true);
    let mut run = Run::on(Disk::new(false), options.clone());
    run.put(b"a", b"1", false).unwrap();
    let mut disk = run.disk;
    disk.mem = disk.mem.unlocked();

    let mut run = Run::on(disk, options);
    run.hold_work = true;
    let _ = run.call(Request::Flush);
    assert!(!run.held.is_empty(), "flush job is held");
    run.put(b"b", b"2", true).unwrap();
    let mut host = reopen(run.disk.crash_image()).expect("reopens");
    assert_eq!(host.get(b"b"), Some(b"2".to_vec()));
    assert_eq!(
        host.get(b"a"),
        Some(b"1".to_vec()),
        "a synced write must not survive while an earlier write is lost"
    );
}

#[test]
fn regression_dur1_new_table_dir_entry_is_synced_before_manifest_commit() {
    let mut run = Run::new(true);
    run.put(b"a", b"1", true).unwrap();
    run.call(Request::Flush).unwrap().unwrap();
    let mut host = reopen(run.disk.crash_image()).expect("the image must reopen");
    assert_eq!(host.get(b"a"), Some(b"1".to_vec()));
}
