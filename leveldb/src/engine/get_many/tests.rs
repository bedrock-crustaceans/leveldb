use super::*;

#[test]
fn sends_in_key_order_and_returns_in_input_order() {
    let mut order = Vec::new();
    let got = Request::get_many(["b", "c", "a"], None, ReadOptions::default(), |request| {
        let Request::Get { key, .. } = request else {
            return Vec::new();
        };
        order.push(key.clone());
        key
    });
    assert_eq!(order, [b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]);
    assert_eq!(got, [b"b".to_vec(), b"c".to_vec(), b"a".to_vec()]);
}
