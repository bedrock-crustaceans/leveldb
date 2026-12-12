use super::*;
use crate::engine::snapshot::SnapshotList;
use crate::util::types::SequenceNumber;
use bytes::Bytes;

#[test]
fn scan_opens_its_iterator_with_its_bounds_first() {
    let snapshot = SnapshotList::new(1).new_snapshot(SequenceNumber::of(7));
    let options = ReadOptions {
        wait_for_pending_writes: true,
        ..ReadOptions::default()
    };
    let mut scan = Scan::new(Bounds::prefix(b"a"))
        .rev()
        .read_options(options)
        .at(snapshot);
    let Scanned::Send(request) = scan.poll(ScanInput::Next) else {
        panic!("a scan opens first");
    };
    let Request::NewIterator {
        snapshot: Some(at),
        bounds,
        options: read,
    } = request
    else {
        panic!("a scan opens a bounded iterator");
    };
    assert_eq!((at, read), (snapshot, options));
    assert_eq!(bounds, Bounds::prefix(b"a"));
    let Scanned::Send(Request::Iter {
        id,
        step: IterStep::SeekLast,
    }) = scan.poll(ScanInput::Answer(Ok(Response::Iterator(IterId(3)))))
    else {
        panic!("a reverse scan seeks to the last entry");
    };
    assert_eq!(id, IterId(3));
    assert!(matches!(
        scan.close_request(),
        Some(Request::CloseIterator(IterId(3)))
    ));
    assert!(scan.close_request().is_none());
    assert!(matches!(scan.poll(ScanInput::Next), Scanned::End));
}

#[test]
fn scan_fails_with_the_error_of_opening_its_iterator() {
    let mut scan = Scan::default();
    assert!(matches!(scan.poll(ScanInput::Next), Scanned::Send(_)));
    let failed = scan.poll(ScanInput::Answer(Err(Error::new(ErrorKind::Io, "open"))));
    assert!(matches!(failed, Scanned::Failed(e) if e.kind() == ErrorKind::Io));
    assert!(scan.is_done());
    assert!(matches!(scan.poll(ScanInput::Next), Scanned::End));

    let mut scan = Scan::default();
    assert!(scan.close_request().is_none());
    assert!(matches!(scan.poll(ScanInput::Next), Scanned::Send(_)));
    let failed = scan.poll(ScanInput::Answer(Ok(Response::Entry(None))));
    assert!(matches!(failed, Scanned::Failed(e) if e.kind() == ErrorKind::InvalidArgument));
}

fn page_of(entries: &[(&[u8], &[u8])], exhausted: bool) -> IterReply {
    let mut page = PageBuilder::new();
    for (key, value) in entries {
        page.push(key, value);
    }
    IterReply::Page(page.finish(exhausted))
}

#[test]
fn pager_serves_a_page_in_place_and_seeks_back_on_a_direction_change() {
    let mut pager = Pager::with_page(3, 1024);
    assert!(matches!(
        pager.start(Move::Next),
        Plan::Send(IterStep::Next { .. })
    ));
    let reply = page_of(&[(b"a", b"1"), (b"b", b"2"), (b"c", b"3")], false);
    assert!(matches!(pager.accept(Ok(reply)), Ok(Plan::Ready(true))));
    assert_eq!(pager.current(), Some((&b"a"[..], &b"1"[..])));
    assert!(matches!(pager.start(Move::Next), Plan::Ready(true)));
    assert_eq!(pager.current(), Some((&b"b"[..], &b"2"[..])));
    let Plan::Send(IterStep::Seek(key)) = pager.start(Move::Prev) else {
        panic!("a direction change seeks back to the cursor");
    };
    assert_eq!(key, b"b".to_vec());
    let sought = IterReply::Entry(Some((Bytes::from_static(b"b"), Bytes::from_static(b"2"))));
    assert!(matches!(
        pager.accept(Ok(sought)),
        Ok(Plan::Send(IterStep::Prev { .. }))
    ));
    let behind = page_of(&[(b"a", b"1")], true);
    assert!(matches!(pager.accept(Ok(behind)), Ok(Plan::Ready(true))));
    assert_eq!(pager.current(), Some((&b"a"[..], &b"1"[..])));
    assert!(matches!(pager.start(Move::Prev), Plan::Ready(false)));
    assert_eq!(pager.current(), None);
}
