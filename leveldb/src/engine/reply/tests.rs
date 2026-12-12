use super::*;
use crate::cursor::PageBuilder;
use bytes::Bytes;

#[test]
fn from_response_takes_matching_answers_and_rejects_others() {
    assert_eq!(
        <Option<Vec<u8>>>::from_response(Response::Value(Some(b"v".to_vec()))).unwrap(),
        Some(b"v".to_vec())
    );
    let mut page = PageBuilder::new();
    page.push(b"k", b"v");
    let page = page.finish(false);
    assert_eq!(
        <Option<Entry>>::from_response(Response::Entries(page)).unwrap(),
        Some((Bytes::from_static(b"k"), Bytes::from_static(b"v")))
    );
    assert_eq!(
        IterReply::from_response(Response::Entry(None)).unwrap(),
        IterReply::Entry(None)
    );
    let e = <Vec<u64>>::from_response(Response::Written).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::Internal);
    assert!(IterReply::from_response(Response::Idle).is_err());
    assert!(<Vec<Option<Vec<u8>>>>::from_response(Response::Value(None)).is_err());
    assert!(IterId::from_responses(vec![]).is_err());
}

#[test]
fn from_responses_keeps_order_and_returns_the_first_error() {
    let values = <Vec<Option<Vec<u8>>>>::from_responses(vec![
        Ok(Response::Value(None)),
        Ok(Response::Value(Some(b"b".to_vec()))),
    ])
    .unwrap();
    assert_eq!(values, vec![None, Some(b"b".to_vec())]);
    let failed = <()>::from_responses(vec![
        Ok(Response::Written),
        Err(Error::new(ErrorKind::Io, "first")),
        Err(Error::new(ErrorKind::NotFound, "second")),
    ])
    .unwrap_err();
    assert_eq!(failed.kind(), ErrorKind::Io);
    assert!(<Vec<Option<Vec<u8>>>>::from_responses(vec![Ok(Response::Written)]).is_err());
}
