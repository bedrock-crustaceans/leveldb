use crate::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum JobPolicy {
    Run,
    Step,
    RunFor(usize),
}

pub struct Direct {
    pub fs: Fs,
    pub rng: Rng,
    pub engine: Engine,
    pub answers: HashMap<u64, Result<Response, Error>>,
    pub fail_reads: usize,
    pub next: u64,
    pub vt: Duration,
    pub base: Time,
    pub policy: JobPolicy,
    pub handouts: HashMap<u64, usize>,
    pub hold_compaction: bool,
    pub held: Vec<(WorkId, Job)>,
    pub ticks: bool,
    pub log: Vec<String>,
}

impl Direct {
    pub fn new(opts: Options, policy: JobPolicy) -> Direct {
        let base = Time::ZERO;
        let mut d = Direct {
            fs: Fs::new(),
            rng: Rng::new(7),
            engine: Engine::open(opts, base).unwrap(),
            answers: HashMap::new(),
            fail_reads: 0,
            next: 1,
            vt: Duration::ZERO,
            base,
            policy,
            handouts: HashMap::new(),
            hold_compaction: false,
            held: Vec::new(),
            ticks: true,
            log: Vec::new(),
        };
        d.pump();
        d
    }

    pub fn feed(&mut self, input: Input) {
        let now = self.base.saturating_add(self.vt);
        self.engine.handle(now, input);
    }

    pub fn pump(&mut self) {
        loop {
            let mut batch = Vec::new();
            let mut cont = false;
            loop {
                match self.engine.poll() {
                    Some(Output::Io(id, req, _)) => batch.push((id, req)),
                    Some(Output::Continue) => cont = true,
                    Some(Output::Done(op, res)) => {
                        self.answers.insert(op.0, res);
                    }
                    Some(Output::Work(id, job))
                        if self.hold_compaction && job.kind() == JobKind::Compaction =>
                    {
                        self.held.push((id, job));
                    }
                    Some(Output::Work(id, job)) => {
                        let n = self.handouts.entry(id.0).or_insert(0);
                        *n += 1;
                        let n = *n;
                        let step = match self.policy {
                            JobPolicy::RunFor(k) => n > k,
                            JobPolicy::Run => false,
                            JobPolicy::Step => true,
                        };
                        if !step {
                            let report = job.run();
                            if let JobReport::Wait(j) = &report {
                                if !format!("{j:?}").contains("held: 0") {
                                    self.log.push("held-wait".into());
                                }
                            }
                            self.feed(Input::Work(id, report));
                        } else {
                            let mut job = job;
                            loop {
                                match job.step() {
                                    JobStep::More => {}
                                    JobStep::Wait => {
                                        self.feed(Input::Work(id, JobReport::Wait(job)));
                                        break;
                                    }
                                    JobStep::Report(report) => {
                                        let done = report.is_done();
                                        self.feed(Input::Work(id, report));
                                        if done {
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Some(Output::Ready(_)) | Some(Output::Abandon(_)) => {}
                    None => match self.engine.deadline().filter(|_| self.ticks) {
                        Some(at) => {
                            self.vt = self.vt.max(at.saturating_since(self.base));
                            self.feed(Input::Tick);
                        }
                        None => break,
                    },
                }
            }
            if batch.is_empty() && !cont {
                return;
            }
            if cont {
                self.feed(Input::Continue);
            }
            for (id, req) in batch {
                let fail = matches!(req, IoRequest::Read { .. }) && self.fail_reads > 0;
                if fail {
                    self.fail_reads -= 1;
                }
                self.log
                    .push(format!("{req:?}").chars().take(100).collect());
                let r = self.fs.execute(req, fail, &mut self.rng);
                self.feed(Input::Completed(id, r));
            }
        }
    }

    pub fn call(&mut self, req: Request) -> Result<Response, Error> {
        let id = self.next;
        self.next += 1;
        self.feed(Input::Request(OpId(id), req));
        self.pump();
        self.answers.remove(&id).expect("answered")
    }

    pub fn put(&mut self, k: &[u8], v: &[u8]) {
        let mut b = WriteBatch::new();
        b.put(k, v);
        self.call(Request::Write {
            batch: b,
            sync: false,
        })
        .unwrap();
    }

    pub fn iter(&mut self, id: IterId, step: IterStep) -> Result<Response, Error> {
        self.call(Request::Iter { id, step })
    }
}

pub fn small_opts() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(512)
        .block_size(64)
        .max_file_size(512)
        .no_compression()
        .no_filter()
        .block_cache_capacity(0)
}

pub fn populated(policy: JobPolicy) -> Direct {
    let mut d = Direct::new(small_opts(), policy);
    for i in 0..300 {
        d.put(
            format!("k{i:04}").as_bytes(),
            format!("value-{i}-padpadpadpad").as_bytes(),
        );
    }
    d.call(Request::Flush).unwrap();
    d.call(Request::WaitIdle).unwrap();
    d
}

pub fn open_iter(d: &mut Direct) -> IterId {
    match d.call(Request::NewIterator {
        snapshot: None,
        bounds: Bounds::all(),
        options: ReadOptions::default(),
    }) {
        Ok(Response::Iterator(id)) => id,
        other => panic!("{other:?}"),
    }
}

pub fn churn(d: &mut Direct, rounds: usize) -> Option<Error> {
    for r in 0..rounds {
        for i in 0..60 {
            let mut b = WriteBatch::new();
            b.put(
                format!("k{:04}", (i * 7 + r) % 120).as_bytes(),
                format!("round-{r}-{i}-padpadpad").as_bytes(),
            );
            if let Err(e) = d.call(Request::Write {
                batch: b,
                sync: false,
            }) {
                return Some(e);
            }
        }
        if let Err(e) = d.call(Request::WaitIdle) {
            return Some(e);
        }
    }
    None
}

impl Direct {
    pub fn submit_async(&mut self, req: Request) -> u64 {
        let id = self.next;
        self.next += 1;
        self.feed(Input::Request(OpId(id), req));
        id
    }
}
