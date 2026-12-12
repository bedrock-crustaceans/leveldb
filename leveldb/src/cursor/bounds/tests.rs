use super::*;
use crate::util::cmp::Comparator;

fn resolved(bounds: Bounds) -> (Bound<Vec<u8>>, Bound<Vec<u8>>) {
    bounds.resolve(&KeyOrder::Bytewise).unwrap()
}

fn inc(key: &[u8]) -> Bound<Vec<u8>> {
    Bound::Included(key.to_vec())
}

fn exc(key: &[u8]) -> Bound<Vec<u8>> {
    Bound::Excluded(key.to_vec())
}

#[test]
fn a_range_keeps_its_bounds() {
    assert_eq!(
        resolved(Bounds::range(b"a".as_slice()..b"c".as_slice())),
        (inc(b"a"), exc(b"c"))
    );
    assert_eq!(
        resolved(Bounds::range((
            Bound::Excluded(b"a".to_vec()),
            Bound::Included(b"c".to_vec())
        ))),
        (exc(b"a"), inc(b"c"))
    );
    assert_eq!(
        resolved(Bounds::range(b"a".to_vec()..)),
        (inc(b"a"), Bound::Unbounded)
    );
}

#[test]
fn a_bytewise_prefix_ends_at_its_increment() {
    assert_eq!(resolved(Bounds::prefix(b"ab")), (inc(b"ab"), exc(b"ac")));
    assert_eq!(
        resolved(Bounds::prefix([b'a', 0xff])),
        (inc(&[b'a', 0xff]), exc(b"b"))
    );
    assert_eq!(
        resolved(Bounds::prefix([0xff, 0xff])),
        (inc(&[0xff, 0xff]), Bound::Unbounded)
    );
    assert_eq!(Bounds::prefix(b""), Bounds::all());
}

#[test]
fn a_prefix_narrows_a_range() {
    let bounds = Bounds {
        lower: exc(b"abc"),
        upper: inc(b"zz"),
        prefix: Some(b"ab".to_vec()),
    };
    assert_eq!(resolved(bounds), (exc(b"abc"), exc(b"ac")));
    let bounds = Bounds {
        lower: inc(b"a"),
        upper: exc(b"ac"),
        prefix: Some(b"ab".to_vec()),
    };
    assert_eq!(resolved(bounds), (inc(b"ab"), exc(b"ac")));
}

struct Reverse;

impl Comparator for Reverse {
    fn compare(&self, a: &[u8], b: &[u8]) -> Ordering {
        b.cmp(a)
    }
    fn separator(&self, from: &[u8], _: &[u8]) -> Vec<u8> {
        from.to_vec()
    }
    fn successor(&self, key: &[u8]) -> Vec<u8> {
        key.to_vec()
    }
    fn name(&self) -> &'static str {
        "reverse"
    }
}

#[test]
fn a_prefix_needs_a_comparator_that_bounds_it() {
    let cmp = KeyOrder::new(Reverse);
    let e = Bounds::prefix(b"a").resolve(&cmp).unwrap_err();
    assert_eq!(e.kind(), ErrorKind::InvalidArgument);
    assert!(Bounds::range(b"a".as_slice()..).resolve(&cmp).is_ok());
}
