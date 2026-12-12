use super::*;
use crate::util::types::FileNum;

fn next_io(repair: &mut Repair) -> (IoId, IoRequest) {
    match repair.poll() {
        Some(MaintenanceOutput::Io(id, request)) => (id, request),
        other => panic!("expected a request, got {other:?}"),
    }
}

#[test]
fn test_repair_closes_its_writer_when_an_append_fails() {
    let mut repair = Repair::new(Options::default()).unwrap();
    let (id, request) = next_io(&mut repair);
    assert!(matches!(request, IoRequest::Lock));
    repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
    let (id, request) = next_io(&mut repair);
    assert!(matches!(request, IoRequest::List));
    let listing = vec![FileId::Manifest(FileNum::of(1))];
    repair.handle(MaintenanceInput::Completed(
        id,
        Ok(IoDone::Listing(listing)),
    ));
    let (id, request) = next_io(&mut repair);
    let IoRequest::Create(temp) = request else {
        panic!("expected a create, got {request:?}");
    };
    repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
    let (id, request) = next_io(&mut repair);
    assert!(matches!(request, IoRequest::Append(..)));
    let failure = Err(Error::new(ErrorKind::Io, "disk full"));
    repair.handle(MaintenanceInput::Completed(id, failure));
    let (id, request) = next_io(&mut repair);
    assert!(matches!(request, IoRequest::Close(file) if file == temp));
    repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
    let (id, request) = next_io(&mut repair);
    assert!(matches!(request, IoRequest::Unlock));
    repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
    assert!(matches!(
        repair.poll(),
        Some(MaintenanceOutput::Finished(Err(_)))
    ));
}

#[test]
fn test_repair_does_not_close_a_file_it_failed_to_create() {
    let mut repair = Repair::new(Options::default()).unwrap();
    let (id, _) = next_io(&mut repair);
    repair.handle(MaintenanceInput::Completed(id, Ok(IoDone::Done)));
    let (id, _) = next_io(&mut repair);
    let listing = vec![FileId::Manifest(FileNum::of(1))];
    repair.handle(MaintenanceInput::Completed(
        id,
        Ok(IoDone::Listing(listing)),
    ));
    let (id, request) = next_io(&mut repair);
    assert!(matches!(request, IoRequest::Create(_)));
    let failure = Err(Error::new(ErrorKind::Io, "disk full"));
    repair.handle(MaintenanceInput::Completed(id, failure));
    let (_, request) = next_io(&mut repair);
    assert!(matches!(request, IoRequest::Unlock));
}
