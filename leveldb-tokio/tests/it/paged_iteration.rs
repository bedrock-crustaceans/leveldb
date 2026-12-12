use leveldb_tokio::{Db, Options};

use std::collections::BTreeMap;

fn options() -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(4 << 10)
}

fn key(i: usize) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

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

async fn collect(mut entries: leveldb_tokio::Entries) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut found = Vec::new();
    while let Some(entry) = entries.next().await {
        let (key, value) = entry.unwrap();
        found.push((key.to_vec(), value.to_vec()));
    }
    found
}

#[tokio::test]
async fn db_cursor_matches_a_model_through_random_moves() {
    let db = Db::open_in_memory(options()).await.unwrap();
    let model = populate(&db).await;
    let keys: Vec<Vec<u8>> = model.keys().cloned().collect();
    let iter = db.cursor().await.unwrap();

    let mut position: Option<usize> = None;
    let mut state = 99u32;
    for step in 0..4000 {
        state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
        let choice = (state >> 10) % 20;
        let expected = match choice {
            0 => {
                position = Some(0);
                Some(0)
            }
            1 => {
                position = Some(keys.len() - 1);
                position
            }
            2 => {
                let target = key(((state >> 4) % 420) as usize);
                let found = keys.iter().position(|k| *k >= target);
                let got = iter.seek(&target).await.unwrap();
                assert_eq!(
                    got.map(|(k, _)| k.to_vec()),
                    found.map(|i| keys[i].clone()),
                    "step {step}"
                );
                position = found;
                continue;
            }
            3..=11 => match position {
                Some(i) if i + 1 < keys.len() => {
                    position = Some(i + 1);
                    position
                }
                Some(_) => {
                    position = None;
                    None
                }
                None => None,
            },
            _ => match position {
                Some(i) if i > 0 => {
                    position = Some(i - 1);
                    position
                }
                Some(_) => {
                    position = None;
                    None
                }
                None => None,
            },
        };
        let got = match choice {
            0 => iter.seek_to_first().await.unwrap(),
            1 => iter.seek_to_last().await.unwrap(),
            3..=11 => iter.advance().await.unwrap(),
            _ => iter.prev().await.unwrap(),
        };
        let expected = expected.map(|i| (keys[i].clone(), model[&keys[i]].clone()));
        let got = got.map(|(k, v)| (k.to_vec(), v.to_vec()));
        assert_eq!(got, expected, "step {step} choice {choice}");
        if position.is_none() {
            iter.seek_to_first().await.unwrap();
            position = Some(0);
        }
    }
}

#[tokio::test]
async fn db_iterator_yields_everything_in_order() {
    let db = Db::open_in_memory(options()).await.unwrap();
    let model = populate(&db).await;
    let all = collect(db.iter()).await;
    assert_eq!(all, model.into_iter().collect::<Vec<_>>());
}

#[tokio::test]
async fn db_iterator_and_pages_match_the_model() {
    let source = Db::open_in_memory(options()).await.unwrap();
    let model = populate(&source).await;
    let db = Db::open_in_memory(options()).await.unwrap();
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
    let db = Db::open_in_memory(Options::default().create_if_missing(true))
        .await
        .unwrap();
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
