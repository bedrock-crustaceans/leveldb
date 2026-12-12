mod support;

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::time::{Duration, Instant};

use leveldb_tokio::files::{FileId, MemFiles};
use leveldb_tokio::{Cursor, Db, Entry, Options};
use support::scratch::SplitMix;

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;
type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn with_buffer(bytes: usize) -> Options {
    Options::default()
        .create_if_missing(true)
        .write_buffer_size(bytes)
}

async fn roomy_db() -> Db {
    Db::open_with(MemFiles::new(), with_buffer(4 << 20))
        .await
        .unwrap()
}

fn just_key(entry: Option<Entry>) -> Option<Vec<u8>> {
    entry.map(|(k, _)| k.to_vec())
}

fn owned(entry: &Entry) -> (Vec<u8>, Vec<u8>) {
    (entry.0.to_vec(), entry.1.to_vec())
}

async fn scan_up(cursor: &Cursor) -> Pairs {
    let mut found = Vec::new();
    let mut at = cursor.seek_to_first().await.unwrap();
    while let Some(entry) = at {
        found.push(owned(&entry));
        at = cursor.advance().await.unwrap();
    }
    found
}

async fn scan_down(cursor: &Cursor) -> Pairs {
    let mut found = Vec::new();
    let mut at = cursor.seek_to_last().await.unwrap();
    while let Some(entry) = at {
        found.push(owned(&entry));
        at = cursor.prev().await.unwrap();
    }
    found.reverse();
    found
}

fn table_ids(files: &MemFiles) -> HashSet<FileId> {
    files
        .files()
        .into_keys()
        .filter(|id| matches!(id, FileId::Table(_)))
        .collect()
}

async fn eventually(limit: Duration, mut check: impl FnMut() -> bool) -> bool {
    let give_up = Instant::now() + limit;
    while Instant::now() < give_up {
        if check() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    check()
}

fn numbered(n: u32) -> Vec<u8> {
    format!("key{n:04}").into_bytes()
}

async fn two_tier_fixture(db: &Db) {
    for n in 0..100 {
        db.put(format!("a{n:03}"), b"table").await.unwrap();
    }
    db.flush().await.expect("flush");
    for n in 0..100 {
        db.put(format!("b{n:03}"), b"mem").await.unwrap();
    }
}

async fn table_a_c_with_memtable_b() -> Db {
    let db = roomy_db().await;
    db.put(b"a", b"1").await.unwrap();
    db.put(b"c", b"3").await.unwrap();
    db.flush().await.expect("flush");
    db.put(b"b", b"2").await.unwrap();
    db
}

#[tokio::test]
async fn seek_then_prev_after_seek_to_last() {
    let db = table_a_c_with_memtable_b().await;
    let cur = db.cursor().await.unwrap();
    assert_eq!(
        just_key(cur.seek_to_last().await.unwrap()),
        Some(b"c".to_vec())
    );
    assert_eq!(just_key(cur.seek(b"c").await.unwrap()), Some(b"c".to_vec()));
    assert_eq!(just_key(cur.prev().await.unwrap()), Some(b"b".to_vec()));
}

#[tokio::test]
async fn seek_then_prev_after_a_prev() {
    let db = table_a_c_with_memtable_b().await;
    let cur = db.cursor().await.unwrap();
    cur.seek(b"c").await.unwrap();
    assert_eq!(just_key(cur.prev().await.unwrap()), Some(b"b".to_vec()));
    assert_eq!(just_key(cur.seek(b"c").await.unwrap()), Some(b"c".to_vec()));
    assert_eq!(just_key(cur.prev().await.unwrap()), Some(b"b".to_vec()));
}

#[tokio::test]
async fn snapshot_seek_ignores_newer_versions_whatever_the_layout() {
    for flush_old in [false, true] {
        for flush_new in [false, true] {
            let db = roomy_db().await;
            db.put(b"k039", b"v").await.unwrap();
            let snap = db.snapshot().await.unwrap();
            if flush_old {
                db.flush().await.expect("flush");
            }
            db.put(b"k038", b"x").await.unwrap();
            db.delete(b"k039").await.unwrap();
            if flush_new {
                db.flush().await.expect("flush");
            }

            let cur = snap.cursor().await.unwrap();
            assert_eq!(
                just_key(cur.seek(b"k038").await.unwrap()),
                Some(b"k039".to_vec()),
                "flush_old={flush_old} flush_new={flush_new}"
            );
        }
    }
}

#[tokio::test]
async fn heavy_scanning_triggers_a_seek_compaction() {
    let files = MemFiles::new();
    let db = Db::open_with(files.clone(), with_buffer(4 << 20))
        .await
        .unwrap();

    for _ in 0..2 {
        for n in 0..100 {
            db.put(format!("key{n:03}"), vec![b'x'; 10_000])
                .await
                .unwrap();
        }
        db.flush().await.expect("flush");
    }
    let before = table_ids(&files);
    assert_eq!(before.len(), 2);

    for _ in 0..100 {
        let cur = db.cursor().await.unwrap();
        let mut at = cur.seek_to_first().await.unwrap();
        while at.is_some() {
            at = cur.advance().await.unwrap();
        }
    }

    let rewritten = eventually(Duration::from_secs(5), || {
        !table_ids(&files).is_subset(&before)
    })
    .await;
    assert!(rewritten, "read sampling never scheduled a compaction");
    assert_eq!(scan_up(&db.cursor().await.unwrap()).await.len(), 100);
}

#[tokio::test]
async fn cursors_and_snapshots_are_immune_to_compaction() {
    let db = Db::open_with(MemFiles::new(), with_buffer(4 * 1024))
        .await
        .unwrap();
    let mut model = Model::new();
    for n in 0..200u32 {
        let value = vec![b'a' + (n % 26) as u8; 100];
        db.put(numbered(n), &value).await.unwrap();
        model.insert(numbered(n), value);
    }
    for n in (0..200).step_by(7) {
        db.delete(numbered(n)).await.unwrap();
        model.remove(&numbered(n));
    }
    let expected: Pairs = model.into_iter().collect();

    let snap = db.snapshot().await.unwrap();
    let up = db.cursor().await.unwrap();
    let down = db.cursor().await.unwrap();
    for round in 0..3 {
        for n in 0..200 {
            if (n + round) % 3 == 0 {
                db.delete(numbered(n)).await.unwrap();
            } else {
                db.put(numbered(n), b"overwritten").await.unwrap();
            }
        }
        db.flush().await.expect("flush");
        db.compact_range(None, None).await.unwrap();
    }

    assert_eq!(scan_up(&up).await, expected);
    assert_eq!(scan_down(&down).await, expected);
    assert_eq!(scan_up(&snap.cursor().await.unwrap()).await, expected);
    for (k, v) in &expected {
        assert_eq!(snap.get(k).await.unwrap().as_ref(), Some(v));
    }
    assert_eq!(snap.get(numbered(0)).await.unwrap(), None);
}

#[tokio::test]
async fn snapshots_sharing_a_sequence_keep_their_versions() {
    let db = roomy_db().await;
    let before_any_write = db.snapshot().await.unwrap();
    db.put(b"a", b"1").await.unwrap();
    let twin_a = db.snapshot().await.unwrap();
    let twin_b = db.snapshot().await.unwrap();
    assert_eq!(twin_a.sequence(), twin_b.sequence());
    db.put(b"a", b"2").await.unwrap();
    db.delete(b"a").await.unwrap();

    drop(twin_a);
    db.flush().await.expect("flush");
    db.compact_range(None, None).await.unwrap();

    assert_eq!(twin_b.get(b"a").await.unwrap(), Some(b"1".to_vec()));
    assert_eq!(before_any_write.get(b"a").await.unwrap(), None);
    assert_eq!(db.get(b"a").await.unwrap(), None);
}

#[tokio::test]
async fn cursor_keeps_working_after_the_db_handle_is_dropped() {
    let db = roomy_db().await;
    two_tier_fixture(&db).await;
    let cur = db.cursor().await.unwrap();
    drop(db);
    assert_eq!(scan_up(&cur).await.len(), 200);
    assert_eq!(scan_down(&cur).await.len(), 200);
}

#[tokio::test]
async fn snapshot_keeps_working_after_the_db_handle_is_dropped() {
    let db = roomy_db().await;
    two_tier_fixture(&db).await;
    let snap = db.snapshot().await.unwrap();
    drop(db);
    assert_eq!(snap.get(b"a000").await.unwrap(), Some(b"table".to_vec()));
}

#[tokio::test(flavor = "multi_thread")]
async fn scans_during_sequential_inserts_see_a_gapless_prefix() {
    const TOTAL: usize = 3000;
    let name = |n: usize| format!("k{n:08}").into_bytes();

    let db = Db::open_with(MemFiles::new(), with_buffer(8 * 1024))
        .await
        .unwrap();
    let producer = {
        let db = db.clone();
        tokio::spawn(async move {
            for n in 0..TOTAL {
                db.put(name(n), [b'v'; 64]).await.unwrap();
            }
        })
    };

    let mut scans = 0;
    while scans == 0 || !producer.is_finished() {
        scans += 1;
        let cur = db.cursor().await.unwrap();
        let up = scan_up(&cur).await;
        assert_eq!(up, scan_down(&cur).await, "scan {scans}");
        for (n, (k, _)) in up.iter().enumerate() {
            assert_eq!(k, &name(n), "scan {scans}");
        }
    }
    producer.await.unwrap();
}

fn narrow_key(n: usize) -> Vec<u8> {
    format!("k{n:03}").into_bytes()
}

#[derive(Debug)]
enum Move {
    Next,
    Prev,
    Seek(Vec<u8>),
    First,
    Last,
}

async fn apply(cur: &Cursor, mv: &Move) -> Option<Entry> {
    match mv {
        Move::Next => cur.advance().await,
        Move::Prev => cur.prev().await,
        Move::Seek(target) => cur.seek(target).await,
        Move::First => cur.seek_to_first().await,
        Move::Last => cur.seek_to_last().await,
    }
    .unwrap()
}

#[derive(Clone, Copy)]
enum Spot {
    Fresh,
    On(usize),
    Off,
}

fn next_spot(mv: &Move, at: Spot, keys: &[&Vec<u8>]) -> Spot {
    let to_index = |idx: Option<usize>| idx.map_or(Spot::Off, Spot::On);
    match (mv, at) {
        (Move::Next, Spot::Fresh) | (Move::First, _) => to_index((!keys.is_empty()).then_some(0)),
        (Move::Next, Spot::On(p)) => to_index(Some(p + 1).filter(|&p| p < keys.len())),
        (Move::Prev, Spot::On(p)) => to_index(p.checked_sub(1)),
        (Move::Next | Move::Prev, Spot::Off) => Spot::Off,
        (Move::Prev, Spot::Fresh) => Spot::Fresh,
        (Move::Seek(target), _) => to_index(keys.iter().position(|k| *k >= target)),
        (Move::Last, _) => to_index(keys.len().checked_sub(1)),
    }
}

async fn random_walk(cur: &Cursor, model: &Model, rng: &mut SplitMix) {
    let keys: Vec<&Vec<u8>> = model.keys().collect();
    let mut at = Spot::Fresh;
    let mut history = Vec::new();
    for _ in 0..300 {
        let mv = match rng.below(5) {
            0 => Move::Next,
            1 => Move::Prev,
            2 => Move::Seek(narrow_key(rng.below(44))),
            3 => Move::First,
            _ => Move::Last,
        };
        let got = apply(cur, &mv).await.map(|e| owned(&e));
        at = next_spot(&mv, at, &keys);
        history.push(mv);
        let wanted = match at {
            Spot::On(p) => Some((keys[p].clone(), model[keys[p]].clone())),
            Spot::Fresh | Spot::Off => None,
        };
        assert_eq!(got, wanted, "after {history:?}");
    }
}

async fn compare_with_model(buffer: usize, seeds: Range<u64>) {
    for seed in seeds {
        let db = Db::open_with(MemFiles::new(), with_buffer(buffer))
            .await
            .unwrap();
        let mut rng = SplitMix::new(seed);
        let mut model = Model::new();
        let mut frozen = None;
        for round in 0..8 {
            if round == 4 {
                frozen = Some((db.snapshot().await.unwrap(), model.clone()));
            }
            for _ in 0..60 {
                let key = narrow_key(rng.below(40));
                if rng.below(3) == 0 {
                    db.delete(&key).await.unwrap();
                    model.remove(&key);
                } else {
                    let value = format!("v{round}-{}", rng.below(1000)).into_bytes();
                    db.put(&key, &value).await.unwrap();
                    model.insert(key, value);
                }
            }
            match rng.below(3) {
                0 => {
                    db.flush().await.expect("flush");
                    db.wait_idle().await.unwrap();
                }
                1 => db.flush().await.unwrap(),
                _ => {}
            }
        }

        random_walk(&db.cursor().await.unwrap(), &model, &mut rng).await;
        let (snap, snap_model) = frozen.unwrap();
        random_walk(&snap.cursor().await.unwrap(), &snap_model, &mut rng).await;
    }
}

#[tokio::test]
async fn random_cursor_walks_match_model_with_large_buffer() {
    compare_with_model(4 << 20, 0..20).await;
}

#[tokio::test]
async fn random_cursor_walks_match_model_with_tiny_buffer() {
    compare_with_model(1024, 0..20).await;
}
