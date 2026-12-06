use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};

use leveldb_tokio::files::{FileId, MemFiles};
use leveldb_tokio::{Cursor, Db, Options};

type Entries = Vec<(Vec<u8>, Vec<u8>)>;

fn options(write_buffer_size: usize) -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(write_buffer_size)
}

async fn open() -> Db {
    Db::open_with(MemFiles::new(), options(4 << 20))
        .await
        .unwrap()
}

fn key_of(entry: Option<leveldb_tokio::Entry>) -> Option<Vec<u8>> {
    entry.map(|(k, _)| k.to_vec())
}

async fn entries_forward(it: &Cursor) -> Entries {
    let mut out = vec![];
    let mut entry = it.seek_to_first().await.unwrap();
    while let Some(e) = entry {
        out.push((e.0.to_vec(), e.1.to_vec()));
        entry = it.advance().await.unwrap();
    }
    out
}

async fn entries_backward(it: &Cursor) -> Entries {
    let mut out = vec![];
    let mut entry = it.seek_to_last().await.unwrap();
    while let Some(e) = entry {
        out.push((e.0.to_vec(), e.1.to_vec()));
        entry = it.prev().await.unwrap();
    }
    out.reverse();
    out
}

fn table_files(io: &MemFiles) -> HashSet<FileId> {
    io.files()
        .into_keys()
        .filter(|f| matches!(f, FileId::Table(_)))
        .collect()
}

async fn wait_until(timeout: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cond()
}

fn key(i: u32) -> Vec<u8> {
    format!("key{i:04}").into_bytes()
}

async fn fill_table_and_memtable(store: &Db) {
    for i in 0..100 {
        store
            .put(format!("a{i:03}").as_bytes(), b"table")
            .await
            .unwrap();
    }
    store.flush().await.unwrap();
    for i in 0..100 {
        store
            .put(format!("b{i:03}").as_bytes(), b"mem")
            .await
            .unwrap();
    }
}

async fn assert_full_scans(it: &Cursor) {
    assert_eq!(entries_forward(it).await.len(), 200);
    assert_eq!(entries_backward(it).await.len(), 200);
}

async fn split_a_c_table_b_memtable() -> Db {
    let store = open().await;
    store.put(b"a", b"1").await.unwrap();
    store.put(b"c", b"3").await.unwrap();
    store.flush().await.unwrap();
    store.put(b"b", b"2").await.unwrap();
    store
}

#[tokio::test]
async fn prev_after_seek_following_seek_to_last() {
    let store = split_a_c_table_b_memtable().await;
    let it = store.cursor().await.unwrap();
    assert_eq!(
        key_of(it.seek_to_last().await.unwrap()),
        Some(b"c".to_vec())
    );
    assert_eq!(key_of(it.seek(b"c").await.unwrap()), Some(b"c".to_vec()));
    assert_eq!(key_of(it.prev().await.unwrap()), Some(b"b".to_vec()));
}

#[tokio::test]
async fn prev_after_seek_following_prev() {
    let store = split_a_c_table_b_memtable().await;
    let it = store.cursor().await.unwrap();
    it.seek(b"c").await.unwrap();
    assert_eq!(key_of(it.prev().await.unwrap()), Some(b"b".to_vec()));
    assert_eq!(key_of(it.seek(b"c").await.unwrap()), Some(b"c".to_vec()));
    assert_eq!(key_of(it.prev().await.unwrap()), Some(b"b".to_vec()));
}

#[tokio::test]
async fn seek_at_snapshot_skips_newer_entries_in_every_layout() {
    for (flush_old, flush_new) in [(false, false), (false, true), (true, false), (true, true)] {
        let store = open().await;
        store.put(b"k039", b"v").await.unwrap();
        let snap = store.snapshot().await.unwrap();
        if flush_old {
            store.flush().await.unwrap();
        }
        store.put(b"k038", b"x").await.unwrap();
        store.delete(b"k039").await.unwrap();
        if flush_new {
            store.flush().await.unwrap();
        }

        let it = snap.cursor().await.unwrap();
        assert_eq!(
            key_of(it.seek(b"k038").await.unwrap()),
            Some(b"k039".to_vec()),
            "flush_old={flush_old} flush_new={flush_new}"
        );
    }
}

#[tokio::test]
async fn read_sampling_schedules_seek_compaction() {
    let io = MemFiles::new();
    let store = Db::open_with(io.clone(), options(4 << 20)).await.unwrap();

    let val = vec![b'x'; 10_000];
    for _ in 0..2 {
        for i in 0..100 {
            store
                .put(format!("key{i:03}").as_bytes(), &val)
                .await
                .unwrap();
        }
        store.flush().await.unwrap();
    }
    let flushed = table_files(&io);
    assert_eq!(flushed.len(), 2);

    for _ in 0..100 {
        let it = store.cursor().await.unwrap();
        let mut entry = it.seek_to_first().await.unwrap();
        while entry.is_some() {
            entry = it.advance().await.unwrap();
        }
    }

    assert!(
        wait_until(Duration::from_secs(5), || {
            !table_files(&io).is_subset(&flushed)
        })
        .await,
        "read sampling did not trigger a seek compaction"
    );
    assert_eq!(
        entries_forward(&store.cursor().await.unwrap()).await.len(),
        100
    );
}

#[tokio::test]
async fn iterators_and_snapshots_are_stable_across_compaction() {
    let store = Db::open_with(MemFiles::new(), options(4 * 1024))
        .await
        .unwrap();
    let mut model = BTreeMap::new();
    for i in 0..200 {
        let v = vec![b'a' + (i % 26) as u8; 100];
        store.put(key(i), &v).await.unwrap();
        model.insert(key(i), v);
    }
    for i in (0..200).step_by(7) {
        store.delete(key(i)).await.unwrap();
        model.remove(&key(i));
    }
    let expected: Entries = model.into_iter().collect();

    let snap = store.snapshot().await.unwrap();
    let forward = store.cursor().await.unwrap();
    let backward = store.cursor().await.unwrap();
    for round in 0..3 {
        for i in 0..200 {
            if (i + round) % 3 == 0 {
                store.delete(key(i)).await.unwrap();
            } else {
                store.put(key(i), b"overwritten").await.unwrap();
            }
        }
        store.flush().await.unwrap();
        store.compact_range(None, None).await.unwrap();
    }

    assert_eq!(entries_forward(&forward).await, expected);
    assert_eq!(entries_backward(&backward).await, expected);
    let at_snap = snap.cursor().await.unwrap();
    assert_eq!(entries_forward(&at_snap).await, expected);
    for (k, v) in &expected {
        assert_eq!(snap.get(k).await.unwrap().as_ref(), Some(v));
    }
    assert_eq!(snap.get(key(0)).await.unwrap(), None);
}

#[tokio::test]
async fn snapshots_with_equal_sequence_survive_compaction() {
    let store = open().await;
    let empty = store.snapshot().await.unwrap();
    store.put(b"a", b"1").await.unwrap();
    let first = store.snapshot().await.unwrap();
    let second = store.snapshot().await.unwrap();
    assert_eq!(first.sequence(), second.sequence());
    store.put(b"a", b"2").await.unwrap();
    store.delete(b"a").await.unwrap();

    drop(first);
    store.flush().await.unwrap();
    store.compact_range(None, None).await.unwrap();

    assert_eq!(second.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(empty.get(b"a").await.unwrap(), None);
    assert_eq!(store.get(b"a").await.unwrap(), None);
}

#[tokio::test]
async fn iterator_outlives_dropped_store() {
    let store = open().await;
    fill_table_and_memtable(&store).await;
    let it = store.cursor().await.unwrap();
    drop(store);
    assert_full_scans(&it).await;
}

#[tokio::test]
async fn snapshot_outlives_dropped_store() {
    let store = open().await;
    fill_table_and_memtable(&store).await;
    let snap = store.snapshot().await.unwrap();
    drop(store);
    assert_eq!(snap.get(b"a000").await.unwrap(), Some(b"table".to_vec()));
    drop(snap);
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_iterators_see_a_consistent_prefix() {
    const WRITES: usize = 3000;
    let ordered_key = |i: usize| format!("k{i:08}").into_bytes();

    let store = Db::open_with(MemFiles::new(), options(8 * 1024))
        .await
        .unwrap();
    let writer = {
        let store = store.clone();
        tokio::spawn(async move {
            for i in 0..WRITES {
                store.put(ordered_key(i), [b'v'; 64]).await.unwrap();
            }
        })
    };

    let mut rounds = 0;
    while !writer.is_finished() || rounds == 0 {
        rounds += 1;
        let it = store.cursor().await.unwrap();
        let forward = entries_forward(&it).await;
        assert_eq!(forward, entries_backward(&it).await, "round {rounds}");
        for (i, (k, _)) in forward.iter().enumerate() {
            assert_eq!(k, &ordered_key(i), "round {rounds}");
        }
    }
    writer.await.unwrap();
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

fn model_key(i: u64) -> Vec<u8> {
    format!("k{i:03}").into_bytes()
}

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

async fn check_iterator_against_model(iter: &Cursor, model: &Model, rng: &mut Rng) {
    let keys: Vec<&Vec<u8>> = model.keys().collect();
    let mut pos: Option<Option<usize>> = None;
    let mut ops = vec![];
    for _ in 0..300 {
        let got = match rng.below(5) {
            0 => {
                let got = iter.advance().await.unwrap();
                pos = Some(match pos {
                    None => (!keys.is_empty()).then_some(0),
                    Some(p) => p.map(|p| p + 1).filter(|&p| p < keys.len()),
                });
                ops.push("next".to_string());
                got
            }
            1 => {
                let got = iter.prev().await.unwrap();
                pos = pos.map(|p| p.and_then(|p| p.checked_sub(1)));
                ops.push("prev".to_string());
                got
            }
            2 => {
                let target = model_key(rng.below(44));
                let got = iter.seek(&target).await.unwrap();
                pos = Some(keys.iter().position(|k| **k >= target));
                ops.push(format!("seek {}", String::from_utf8_lossy(&target)));
                got
            }
            3 => {
                let got = iter.seek_to_first().await.unwrap();
                pos = Some((!keys.is_empty()).then_some(0));
                ops.push("seek_to_first".to_string());
                got
            }
            _ => {
                let got = iter.seek_to_last().await.unwrap();
                pos = Some(keys.len().checked_sub(1));
                ops.push("seek_to_last".to_string());
                got
            }
        };
        let expected = pos
            .flatten()
            .map(|p| (keys[p].clone(), model[keys[p]].clone()));
        let got = got.map(|(k, v)| (k.to_vec(), v.to_vec()));
        assert_eq!(got, expected, "after {ops:?}");
    }
}

async fn iterator_model(write_buffer_size: usize, seeds: std::ops::Range<u64>) {
    for seed in seeds {
        let store = Db::open_with(MemFiles::new(), options(write_buffer_size))
            .await
            .unwrap();
        let mut rng = Rng(seed + 1);
        let mut model = Model::new();
        let mut snapshot = None;
        for round in 0..8 {
            if round == 4 {
                snapshot = Some((store.snapshot().await.unwrap(), model.clone()));
            }
            for _ in 0..60 {
                let key = model_key(rng.below(40));
                if rng.below(3) == 0 {
                    store.delete(&key).await.unwrap();
                    model.remove(&key);
                } else {
                    let value = format!("v{}-{}", round, rng.below(1000)).into_bytes();
                    store.put(&key, &value).await.unwrap();
                    model.insert(key, value);
                }
            }
            match rng.below(3) {
                0 => {
                    store.flush().await.unwrap();
                    store.wait_idle().await.unwrap();
                }
                1 => store.flush().await.unwrap(),
                _ => {}
            }
        }

        let iter = store.cursor().await.unwrap();
        check_iterator_against_model(&iter, &model, &mut rng).await;
        let (snapshot, snapshot_model) = snapshot.unwrap();
        let iter = snapshot.cursor().await.unwrap();
        check_iterator_against_model(&iter, &snapshot_model, &mut rng).await;
    }
}

#[tokio::test]
async fn iterator_model_default_write_buffer() {
    iterator_model(4 << 20, 0..20).await;
}

#[tokio::test]
async fn iterator_model_small_write_buffer() {
    iterator_model(1024, 0..20).await;
}
