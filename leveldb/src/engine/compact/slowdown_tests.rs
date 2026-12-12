use crate::engine::Time;
use crate::engine::core::{Input, OpId, Output, Request, Response};
use crate::engine::machine::Engine;
use crate::engine::test_host::{MemHost, opts, put};
use crate::engine::work::JobKind;

fn drain(host: &mut MemHost, engine: &mut Engine) -> (Vec<Output>, bool) {
    let mut finished = Vec::new();
    while let Some(output) = engine.poll() {
        match output {
            Output::Io(id, request, _) => {
                let result = host.execute_for_test(request);
                engine.handle(Time::ZERO, Input::Completed(id, result));
            }
            Output::Work(_, job) if job.kind() == JobKind::Compaction => {}
            Output::Work(id, job) => {
                engine.handle(Time::ZERO, Input::Work(id, job.run()));
            }
            other => finished.push(other),
        }
    }
    (finished, engine.deadline().is_some())
}

#[test]
fn writes_are_delayed_once_level_zero_is_crowded() {
    let mut host = MemHost::new();
    let mut engine = Engine::open(opts(), Time::ZERO).unwrap();
    let _ = drain(&mut host, &mut engine);
    let mut id = 0_u64;
    let mut request = |engine: &mut Engine, host: &mut MemHost, request: Request| {
        id += 1;
        engine.handle(Time::ZERO, Input::Request(OpId(id), request));
        drain(host, engine)
    };
    for round in 0..30_u8 {
        for key in 0..4_u8 {
            request(&mut engine, &mut host, put(&[key], &[round; 8]));
        }
        request(&mut engine, &mut host, Request::Flush);
        if engine.level_file_counts()[0] >= 8 {
            break;
        }
    }
    assert!(
        engine.level_file_counts()[0] >= 8,
        "level 0 filled up without compaction"
    );

    let (done, delayed) = request(&mut engine, &mut host, put(b"slow", b"1"));
    assert!(delayed, "the write is held back by a delay");
    assert!(
        done.is_empty(),
        "and is not answered before the delay is over"
    );
    let at = engine.deadline().unwrap();
    engine.handle(at, Input::Tick);
    let (done, delayed) = drain(&mut host, &mut engine);
    assert!(!delayed, "a write is delayed once, not twice");
    assert!(matches!(
        done.first(),
        Some(Output::Done(_, Ok(response))) if *response == Response::Written
    ));
}
