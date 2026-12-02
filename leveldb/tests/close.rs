mod support;

use leveldb::engine::{FileId, OpId, Request, Response};
use leveldb::{ErrorKind, Options, WriteBatch};
use support::{Host, Mem, Order, key, value};

fn options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(4096)
}

fn tables(mem: &Mem) -> usize {
    mem.files()
        .keys()
        .filter(|f| matches!(f, FileId::Table(_)))
        .count()
}

fn write(i: usize) -> Request {
    let mut batch = WriteBatch::new();
    batch.put(&key(i), &value(i));
    Request::Write { batch, sync: true }
}

fn assert_unlocked_last(host: &Host) {
    let log = &host.log;
    assert_eq!(log.last().map(String::as_str), Some("Unlock"), "{log:?}");
    assert_eq!(log.iter().filter(|name| *name == "Unlock").count(), 1);
}

#[test]
fn test_close_flushes_and_the_database_opens_again_at_once() {
    for order in [Order::Forward, Order::Reverse] {
        let mut host = Host::open(Mem::new(), options(), order);
        for i in 0..50 {
            host.put(&key(i), &value(i)).unwrap();
        }
        assert_eq!(host.close(true).unwrap(), Response::Closed);
        assert!(tables(&host.mem) > 0);
        assert_unlocked_last(&host);
        let mut again = Host::open(host.mem, options(), order);
        for i in 0..50 {
            assert_eq!(again.get(&key(i)), Some(value(i)));
        }
    }
}

#[test]
fn test_closing_without_a_flush_keeps_the_log_and_the_database_opens_again_at_once() {
    for order in [Order::Forward, Order::Reverse] {
        let mut host = Host::open(
            Mem::new(),
            Options::default().create_if_missing(true),
            order,
        );
        for i in 0..20 {
            host.put(&key(i), &value(i)).unwrap();
        }
        host.close(false).unwrap();
        assert_eq!(tables(&host.mem), 0);
        assert_unlocked_last(&host);
        let mut again = Host::open(host.mem, options(), order);
        for i in 0..20 {
            assert_eq!(again.get(&key(i)), Some(value(i)));
        }
    }
}

#[test]
fn test_close_with_pending_requests_answers_each_and_unlocks_last() {
    for order in [Order::Forward, Order::Reverse] {
        let mut host = Host::open(Mem::new(), options(), order);
        let writes: Vec<OpId> = (0..30).map(|i| host.submit(write(i))).collect();
        let others = [
            host.submit(Request::Flush),
            host.submit(Request::CompactRange {
                from: None,
                to: None,
            }),
            host.submit(Request::WaitIdle),
            host.submit(Request::ApproximateSizes(vec![(key(0), key(10))])),
        ];
        let close = host.submit(Request::Close { flush: true });
        host.pump();
        assert!(host.answer(close).unwrap().is_ok());
        assert_unlocked_last(&host);

        let mut written = Vec::new();
        for (i, op) in writes.iter().enumerate() {
            match host.answer(*op).expect("every write is answered") {
                Ok(_) => written.push(i),
                Err(e) => assert_eq!(e.kind(), ErrorKind::Closed, "write {i}"),
            }
        }
        for op in others {
            if let Err(e) = host.answer(op).expect("every request is answered") {
                assert_eq!(e.kind(), ErrorKind::Closed);
            }
        }
        let mut again = Host::open(host.mem, options(), order);
        for i in 0..30 {
            let expected = written.contains(&i).then(|| value(i));
            assert_eq!(again.get(&key(i)), expected, "key {i}");
        }
    }
}

#[test]
fn test_requests_after_a_close_fail_with_closed() {
    let mut host = Host::open(Mem::new(), options(), Order::Forward);
    host.close(true).unwrap();
    assert_eq!(host.put(b"a", b"1").unwrap_err().kind(), ErrorKind::Closed);
    assert_eq!(host.close(true).unwrap_err().kind(), ErrorKind::Closed);
}

#[test]
fn test_a_flush_waits_for_a_write_submitted_before_it() {
    for order in [Order::Forward, Order::Reverse] {
        let mut host = Host::open(Mem::new(), options(), order);
        let put = host.submit(write(1));
        let flush = host.submit(Request::Flush);
        host.pump();
        assert!(host.answer(flush).unwrap().is_ok());
        assert!(host.answer(put).unwrap().is_ok());
        let order = host.answer_order();
        assert!(
            order.iter().position(|op| *op == OpId(0)) < order.iter().position(|op| *op == OpId(1)),
            "the write was not answered first"
        );
        assert_eq!(host.get(&key(1)), Some(value(1)));
    }
}

#[test]
fn test_wait_idle_waits_for_a_write_submitted_before_it() {
    for order in [Order::Forward, Order::Reverse] {
        let mut host = Host::open(Mem::new(), options(), order);
        let put = host.submit(write(1));
        let idle = host.submit(Request::WaitIdle);
        host.pump();
        assert!(host.answer(idle).unwrap().is_ok());
        assert!(host.answer(put).unwrap().is_ok());
        let answered = host.answer_order();
        assert!(
            answered.iter().position(|op| *op == OpId(0))
                < answered.iter().position(|op| *op == OpId(1)),
            "the write was not answered first"
        );
        assert_eq!(host.get(&key(1)), Some(value(1)));
    }
}

#[test]
fn test_per_file_order_holds_when_requests_complete_in_reverse() {
    let mut host = Host::open(Mem::new(), options(), Order::Reverse);
    let ops: Vec<OpId> = (0..300)
        .map(|i| {
            let mut batch = WriteBatch::new();
            batch.put(b"same-key", format!("{i:05}").as_bytes());
            host.submit(Request::Write { batch, sync: true })
        })
        .collect();
    host.pump();
    for op in ops {
        host.answer(op).unwrap().unwrap();
    }
    assert_eq!(host.get(b"same-key"), Some(b"00299".to_vec()));
    host.flush();
    host.close(true).unwrap();
    let mut reopened = Host::open(host.mem, options(), Order::Reverse);
    assert_eq!(reopened.get(b"same-key"), Some(b"00299".to_vec()));
}
