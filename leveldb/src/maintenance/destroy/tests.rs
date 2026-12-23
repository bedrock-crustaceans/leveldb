use super::*;
use crate::engine::io::IoDone;
use crate::util::types::FileNum;

fn next_io(destroy: &mut Destroy) -> (IoId, IoRequest) {
    match destroy.poll() {
        Some(MaintenanceOutput::Io(id, request)) => (id, request),
        other => panic!("expected a request, got {other:?}"),
    }
}

fn answer(destroy: &mut Destroy, id: IoId, result: IoResult) {
    destroy.handle(MaintenanceInput::Completed(id, result));
}

fn outcome(destroy: &mut Destroy) -> Result<()> {
    match destroy.poll() {
        Some(MaintenanceOutput::Finished(result)) => result,
        other => panic!("expected the end, got {other:?}"),
    }
}

fn locked_and_listed(destroy: &mut Destroy, listing: Result<Vec<FileId>>) {
    let (id, request) = next_io(destroy);
    assert!(matches!(request, IoRequest::Lock));
    answer(destroy, id, Ok(IoDone::Done));
    let (id, request) = next_io(destroy);
    assert!(matches!(request, IoRequest::List));
    answer(destroy, id, listing.map(IoDone::Listing));
}

fn finish_unlocking(destroy: &mut Destroy) {
    let (id, request) = next_io(destroy);
    assert!(matches!(request, IoRequest::Unlock));
    answer(destroy, id, Ok(IoDone::Done));
    let (id, request) = next_io(destroy);
    assert!(matches!(request, IoRequest::Remove(FileId::Lock)));
    answer(destroy, id, Ok(IoDone::Done));
}

fn sync_dir(destroy: &mut Destroy, times: usize) {
    for _ in 0..times {
        let (id, request) = next_io(destroy);
        assert!(matches!(request, IoRequest::SyncDir));
        answer(destroy, id, Ok(IoDone::Done));
    }
}

#[test]
fn a_failed_lock_ends_without_listing() {
    let mut destroy = Destroy::new();
    let (id, _) = next_io(&mut destroy);
    answer(&mut destroy, id, Err(Error::new(ErrorKind::Io, "locked")));
    assert_eq!(outcome(&mut destroy).unwrap_err().kind(), ErrorKind::Io);
    assert!(destroy.poll().is_none());
}

#[test]
fn a_missing_directory_counts_as_already_destroyed() {
    let mut destroy = Destroy::new();
    locked_and_listed(&mut destroy, Err(Error::new(ErrorKind::NotFound, "gone")));
    finish_unlocking(&mut destroy);
    outcome(&mut destroy).unwrap();
}

#[test]
fn a_listing_failure_is_reported_after_unlocking() {
    let mut destroy = Destroy::new();
    locked_and_listed(&mut destroy, Err(Error::new(ErrorKind::Io, "unreadable")));
    finish_unlocking(&mut destroy);
    assert_eq!(outcome(&mut destroy).unwrap_err().kind(), ErrorKind::Io);
}

#[test]
fn an_empty_directory_only_needs_syncing() {
    let mut destroy = Destroy::new();
    locked_and_listed(&mut destroy, Ok(vec![FileId::Lock]));
    sync_dir(&mut destroy, 3);
    finish_unlocking(&mut destroy);
    outcome(&mut destroy).unwrap();
}

#[test]
fn removal_ignores_missing_files_and_stops_after_the_first_real_error() {
    let mut destroy = Destroy::new();
    let mut files: Vec<FileId> = (1..=3).map(|n| FileId::Table(FileNum::of(n))).collect();
    files.push(FileId::Current);
    locked_and_listed(&mut destroy, Ok(files));
    sync_dir(&mut destroy, 1);
    let requests: Vec<_> = (0..3).map(|_| next_io(&mut destroy)).collect();
    assert!(
        requests
            .iter()
            .all(|(_, request)| matches!(request, IoRequest::Remove(FileId::Table(_))))
    );

    answer(
        &mut destroy,
        requests[0].0,
        Err(Error::new(ErrorKind::NotFound, "already gone")),
    );
    answer(
        &mut destroy,
        requests[1].0,
        Err(Error::new(ErrorKind::Io, "first")),
    );
    assert!(destroy.poll().is_none());
    answer(
        &mut destroy,
        requests[2].0,
        Err(Error::new(ErrorKind::Corruption, "second")),
    );

    finish_unlocking(&mut destroy);
    let e = outcome(&mut destroy).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Io);
    assert_eq!(e.message(), "first");
}

#[test]
fn a_repeated_completion_is_ignored() {
    let mut destroy = Destroy::new();
    let (id, _) = next_io(&mut destroy);
    answer(&mut destroy, id, Ok(IoDone::Done));
    answer(&mut destroy, id, Ok(IoDone::Done));
    let (_, request) = next_io(&mut destroy);
    assert!(matches!(request, IoRequest::List));
    assert!(destroy.poll().is_none());
}

#[test]
fn a_failed_unlock_is_the_result() {
    let mut destroy = Destroy::new();
    locked_and_listed(&mut destroy, Ok(Vec::new()));
    sync_dir(&mut destroy, 3);
    let (id, _) = next_io(&mut destroy);
    answer(&mut destroy, id, Err(Error::new(ErrorKind::Io, "unlock")));
    assert_eq!(outcome(&mut destroy).unwrap_err().message(), "unlock");
}
