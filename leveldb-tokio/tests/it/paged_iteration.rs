use crate::support::common::{collect_pairs as collect, create, key, options};
use leveldb_tokio::Db;

use std::collections::BTreeMap;

async fn populate(db: &Db) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut model = BTreeMap::new();
    let mut state = 7u32;
    for round in 0..1500usize {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        let i = ((state >> 8) % 400) as usize;
        if (state >> 4).is_multiple_of(6) {
            db.delete(key(i)).await.unwrap();
            model.remove(&key(i));
        } else {
            let value = format!("value-{round}-{}", "x".repeat(round % 40)).into_bytes();
            db.put(key(i), &value).await.unwrap();
            model.insert(key(i), value);
        }
    }
    model
}

#[tokio::test]
async fn db_iterator_and_pages_match_the_model() {
    let source = Db::open_in_memory(options(4 << 10)).await.unwrap();
    let model = populate(&source).await;
    let db = Db::open_in_memory(options(4 << 10)).await.unwrap();
    for (k, v) in &model {
        db.put(k, v).await.unwrap();
    }
    let expected: Vec<_> = model.into_iter().collect();

    let all = collect(db.iter()).await;
    assert_eq!(all, expected);

    let iter = db.cursor().await.unwrap();
    iter.seek_to_last().await.unwrap();
    let mut backward = vec![expected.last().unwrap().clone()];
    loop {
        let page = iter.prev_page(50, usize::MAX).await.unwrap();
        assert!(page.len() <= 50);
        let exhausted = page.exhausted;
        backward.extend(
            page.into_entries()
                .map(|(key, value)| (key.to_vec(), value.to_vec())),
        );
        if exhausted {
            break;
        }
    }
    backward.reverse();
    assert_eq!(backward, expected);
}

#[tokio::test]
async fn a_scan_over_many_deleted_entries_finds_the_live_one() {
    let db = Db::open_in_memory(create()).await.unwrap();
    let mut puts = leveldb_tokio::WriteBatch::new();
    let mut deletes = leveldb_tokio::WriteBatch::new();
    for i in 0..20_000 {
        puts.put(&key(i), b"v");
        deletes.delete(&key(i));
    }
    deletes.put(&key(20_000), b"live");
    db.write(puts).await.unwrap();
    db.write(deletes).await.unwrap();
    let found = collect(db.iter()).await;
    assert_eq!(found, vec![(key(20_000), b"live".to_vec())]);
}
