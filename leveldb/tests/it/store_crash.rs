use std::collections::BTreeMap;

use leveldb::engine::{Engine, Input, IoRequest, IoResult, OpId, Output, Request, Response};
use leveldb::{Error, ErrorKind, Options, Result, WriteBatch};
use leveldb_test_utils::Mem;
use proptest::prelude::*;

const KEYS: usize = 12;

fn key(i: usize) -> Vec<u8> {
    format!("key{i:02}").into_bytes()
}

fn options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(512)
        .max_file_size(1024)
}

#[derive(Debug, Clone)]
enum Step {
    Write {
        key: usize,
        value: Option<Vec<u8>>,
        sync: bool,
    },
    Flush,
    Compact,
}

#[derive(Debug, Clone, Copy)]
enum Fault {
    Crash,
    Error,
}

fn step_strategy() -> impl Strategy<Value = Step> {
    prop_oneof![
        30 => (0..KEYS, prop::collection::vec(any::<u8>(), 0..64), any::<bool>())
            .prop_map(|(key, value, sync)| Step::Write { key, value: Some(value), sync }),
        8 => (0..KEYS, any::<bool>())
            .prop_map(|(key, sync)| Step::Write { key, value: None, sync }),
        3 => Just(Step::Flush),
        2 => Just(Step::Compact),
    ]
}

struct Harness {
    engine: Engine,
    io: Mem,
    requests: usize,
    fault_at: usize,
    fault: Fault,
    torn_percent: usize,
    crashed: bool,
    next_op: u64,
}

impl Harness {
    fn open(io: Mem, fault_at: usize, fault: Fault, torn_percent: usize) -> Harness {
        let mut harness = Harness {
            engine: Engine::open(options(), leveldb_test_utils::clock()).unwrap(),
            io,
            requests: 0,
            fault_at: usize::MAX,
            fault,
            torn_percent,
            crashed: false,
            next_op: 0,
        };
        let answers = harness.drive();
        assert_eq!(answers.len(), 0);
        assert!(!harness.crashed);
        harness.fault_at = fault_at;
        harness
    }

    fn execute(&mut self, request: IoRequest) -> Option<IoResult> {
        let index = self.requests;
        self.requests += 1;
        if index != self.fault_at {
            return Some(self.io.execute(request));
        }
        match self.fault {
            Fault::Error => {
                if let IoRequest::Close(_) = request {
                    let _ = self.io.execute(request);
                }
                Some(Err(Error::new(ErrorKind::Io, "injected")))
            }
            Fault::Crash => {
                if let IoRequest::Append(file, mut data) = request {
                    data.truncate(data.len() * self.torn_percent / 100);
                    let _ = self.io.execute(IoRequest::Append(file, data));
                }
                self.crashed = true;
                None
            }
        }
    }

    fn drive(&mut self) -> Vec<(OpId, Result<Response>)> {
        let mut answers = Vec::new();
        loop {
            let Some(output) = self.engine.poll() else {
                match self.engine.deadline() {
                    Some(at) => {
                        self.engine
                            .handle(at.max(leveldb_test_utils::clock()), Input::Tick);
                        continue;
                    }
                    None => break,
                }
            };
            match output {
                Output::Io(id, request, _) => match self.execute(request) {
                    Some(result) => self
                        .engine
                        .handle(leveldb_test_utils::clock(), Input::Completed(id, result)),
                    None => return answers,
                },
                Output::Done(op, result) => answers.push((op, result)),
                Output::Ready(result) => {
                    if self.fault_at == usize::MAX {
                        result.unwrap();
                    }
                }
                Output::Abandon(_) => {}
                Output::Continue => self
                    .engine
                    .handle(leveldb_test_utils::clock(), Input::Continue),
                Output::Work(id, job) => {
                    self.engine
                        .handle(leveldb_test_utils::clock(), Input::Work(id, job.run()));
                }
            }
        }
        answers
    }

    fn call(&mut self, request: Request) -> Option<Result<Response>> {
        let op = OpId(self.next_op);
        self.next_op += 1;
        self.engine
            .handle(leveldb_test_utils::clock(), Input::Request(op, request));
        self.drive()
            .into_iter()
            .find(|(id, _)| *id == op)
            .map(|(_, result)| result)
    }
}

fn apply(state: &mut BTreeMap<usize, Vec<u8>>, step: &Step) {
    if let Step::Write { key, value, .. } = step {
        match value {
            Some(value) => state.insert(*key, value.clone()),
            None => state.remove(key),
        };
    }
}

fn recovered_state(image: Mem) -> BTreeMap<usize, Vec<u8>> {
    let mut harness = Harness::open(image, usize::MAX, Fault::Error, 0);
    let mut state = BTreeMap::new();
    for i in 0..KEYS {
        let response = harness
            .call(Request::Get {
                key: key(i),
                snapshot: None,
                options: leveldb::ReadOptions::default(),
            })
            .expect("the recovered engine answers")
            .expect("the recovered engine reads");
        if let Response::Value(Some(value)) = response {
            state.insert(i, value);
        }
    }
    state
}

fn run(
    steps: &[Step],
    fault_at: usize,
    fault: Fault,
    torn_percent: usize,
) -> Result<(), TestCaseError> {
    let mut harness = Harness::open(Mem::new(), fault_at, fault, torn_percent);
    let mut guaranteed = 0;
    let mut attempted = 0;
    for (i, step) in steps.iter().enumerate() {
        if harness.crashed {
            break;
        }
        let request = match step {
            Step::Write {
                key: k,
                value,
                sync,
            } => {
                let mut batch = WriteBatch::new();
                match value {
                    Some(value) => batch.put(&key(*k), value),
                    None => batch.delete(&key(*k)),
                }
                Request::Write { batch, sync: *sync }
            }
            Step::Flush => Request::Flush,
            Step::Compact => Request::CompactRange {
                from: None,
                to: None,
            },
        };
        let is_write = matches!(step, Step::Write { .. });
        if is_write {
            attempted = i + 1;
        }
        match harness.call(request) {
            Some(Ok(_)) => {
                if let Step::Write { sync: true, .. } = step {
                    guaranteed = i + 1;
                }
            }
            Some(Err(_)) | None => {
                if !matches!(fault, Fault::Crash) || harness.crashed {
                    break;
                }
            }
        }
    }

    let mut state = BTreeMap::new();
    let mut candidates = Vec::new();
    for (i, step) in steps.iter().enumerate() {
        if i >= guaranteed && i <= attempted {
            candidates.push(state.clone());
        }
        apply(&mut state, step);
    }
    if steps.len() <= attempted {
        candidates.push(state);
    }

    let recovered = recovered_state(harness.io.unlocked());
    prop_assert!(
        candidates.contains(&recovered),
        "recovered {recovered:?} is no prefix between {guaranteed} and {attempted}"
    );
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    #[test]
    fn crash_leaves_a_prefix_of_the_writes(
        steps in prop::collection::vec(step_strategy(), 1..60),
        fault_at in 0usize..600,
        error in any::<bool>(),
        torn_percent in 0usize..=100,
    ) {
        let fault = if error { Fault::Error } else { Fault::Crash };
        run(&steps, fault_at, fault, torn_percent)?;
    }
}
