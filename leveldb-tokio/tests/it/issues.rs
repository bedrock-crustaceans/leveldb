use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Entry, Options, Snapshot, WriteBatch};

async fn small_buffer_db() -> Db {
    let opts = Options::default()
        .write_buffer_size(10 * 1024)
        .create_if_missing(true);
    Db::open_with(MemFiles::new(), opts).await.unwrap()
}

fn primary_key(n: usize) -> Vec<u8> {
    format!("my_key_{n}").into_bytes()
}

fn shadow_key(n: usize) -> Vec<u8> {
    [primary_key(n).as_slice(), b"_xxx"].concat()
}

async fn write_range(db: &Db, count: usize, keys: fn(usize) -> Vec<u8>, value: Option<&[u8]>) {
    let mut wb = WriteBatch::default();
    for n in 0..count {
        match value {
            Some(v) => wb.put(&keys(n), v),
            None => wb.delete(&keys(n)),
        }
    }
    db.write(wb).await.unwrap();
}

async fn count_entries(db: &Db) -> usize {
    let cursor = db.cursor().await.unwrap();
    let mut seen = 0;
    let mut at = cursor.seek_to_first().await.unwrap();
    while at.is_some() {
        seen += 1;
        at = cursor.advance().await.unwrap();
    }
    seen
}

#[tokio::test]
async fn manual_compaction_does_not_resurrect_or_drop_keys() {
    const TOTAL: usize = 6000;
    let db = small_buffer_db().await;

    write_range(&db, TOTAL, primary_key, Some(b"value for range 1 key")).await;
    write_range(&db, TOTAL, shadow_key, Some(b"value for range 2 key")).await;
    write_range(&db, TOTAL, shadow_key, None).await;

    let lo = primary_key(0);
    let hi = primary_key(TOTAL - 1);
    db.compact_range(Some(&lo), Some(&hi)).await.unwrap();

    assert_eq!(count_entries(&db).await, TOTAL, "wrong live key count");
}

fn key_of(entry: Option<Entry>) -> Vec<u8> {
    entry.expect("cursor should be positioned").0.to_vec()
}

#[tokio::test]
async fn cursor_reverses_direction_without_skipping() {
    let db = small_buffer_db().await;
    for (k, v) in [("1", "b"), ("2", "c"), ("3", "d"), ("4", "e"), ("5", "f")] {
        db.put(k.as_bytes(), v.as_bytes()).await.unwrap();
    }
    let cursor = db.cursor().await.unwrap();
    db.put(b"25", b"cd").await.unwrap();

    assert_eq!(key_of(cursor.seek(b"5").await.unwrap()), b"5");
    assert_eq!(key_of(cursor.prev().await.unwrap()), b"4");
    assert_eq!(key_of(cursor.prev().await.unwrap()), b"3");
    assert_eq!(key_of(cursor.advance().await.unwrap()), b"4");
    assert_eq!(key_of(cursor.advance().await.unwrap()), b"5");
}

struct Churn(u64);

impl Churn {
    fn roll(&mut self, bound: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        usize::try_from(self.0 >> 33).unwrap() % bound
    }

    fn payload(&mut self, slot: usize) -> Vec<u8> {
        let mut out = format!("{slot:08x}").into_bytes();
        out.extend((0..192).map(|_| b'a' + u8::try_from(self.roll(26)).unwrap()));
        out
    }
}

#[tokio::test]
async fn random_churn_with_live_snapshots_stays_consistent() {
    const SLOTS: usize = 800;
    const ROUNDS: usize = 5000;
    const SNAPSHOT_RING: usize = 100;

    let db = small_buffer_db().await;
    let mut rng = Churn(0);
    let mut model: Vec<Option<(Vec<u8>, Vec<u8>)>> = vec![None; SLOTS];
    let mut pinned: Vec<Option<Snapshot>> = (0..SNAPSHOT_RING).map(|_| None).collect();
    let mut live = 0usize;

    for round in 0..ROUNDS {
        let slot = rng.roll(SLOTS);
        let mut wb = WriteBatch::default();

        match model[slot].take() {
            None => {
                let (k, v) = (rng.payload(slot), rng.payload(slot));
                wb.put(&k, &v);
                model[slot] = Some((k, v));
                live += 1;
            }
            Some((k, v)) => {
                let got = db.get(&k).await.unwrap();
                assert_eq!(
                    got.as_deref(),
                    Some(v.as_slice()),
                    "round {round} slot {slot}"
                );
                if live >= SLOTS && rng.roll(100) > 30 {
                    wb.delete(&k);
                    live -= 1;
                } else {
                    let fresh = rng.payload(slot);
                    wb.put(&k, &fresh);
                    model[slot] = Some((k, fresh));
                }
            }
        }
        db.write(wb).await.unwrap();

        if rng.roll(10) == 0 {
            let at = rng.roll(SNAPSHOT_RING);
            pinned[at] = Some(db.snapshot().await.unwrap());
        }
    }
}
