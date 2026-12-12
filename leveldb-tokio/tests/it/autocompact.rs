use leveldb_tokio::files::MemFiles;
use leveldb_tokio::{Db, Options};

const ENTRY_BYTES: usize = 10 * 1024;
const ENTRIES: usize = 1024;
const MAX_SCAN_PASSES: usize = 100;

fn name(n: usize) -> Vec<u8> {
    format!("key{n:06}").into_bytes()
}

async fn open_small_files() -> Db {
    let opts = Options::default()
        .create_if_missing(true)
        .write_buffer_size(200 * 1024)
        .max_file_size(200 * 1024);
    Db::open_with(MemFiles::new(), opts).await.unwrap()
}

async fn span_bytes(db: &Db, from: usize, to: usize) -> u64 {
    let (lo, hi) = (name(from), name(to));
    db.approximate_sizes(&[(&lo[..], &hi[..])]).await.unwrap()[0]
}

async fn settle(db: &Db) {
    db.flush().await.unwrap();
    db.wait_idle().await.unwrap();
}

async fn scan_up_to(db: &Db, stop: &[u8]) {
    let cursor = db.cursor().await.unwrap();
    let mut at = cursor.seek_to_first().await.unwrap();
    while let Some((k, _)) = at {
        if k >= *stop {
            break;
        }
        at = cursor.advance().await.unwrap();
    }
    drop(cursor);
    db.wait_idle().await.unwrap();
}

async fn reads_trigger_compaction_of_deleted_prefix(boundary: usize) {
    let db = open_small_files().await;
    let payload = vec![b'x'; ENTRY_BYTES];

    for n in 0..ENTRIES {
        db.put(name(n), &payload).await.unwrap();
    }
    settle(&db).await;
    for n in 0..ENTRIES {
        db.delete(name(n)).await.unwrap();
    }
    settle(&db).await;

    let prefix_before = span_bytes(&db, 0, boundary).await;
    let suffix_before = span_bytes(&db, boundary, ENTRIES).await;
    let stop = name(boundary);

    let mut passes = 0;
    while span_bytes(&db, 0, boundary).await > prefix_before / 10 {
        assert!(
            passes < MAX_SCAN_PASSES,
            "compaction never reclaimed the prefix"
        );
        scan_up_to(&db, &stop).await;
        passes += 1;
    }

    let suffix_after = span_bytes(&db, boundary, ENTRIES).await;
    assert!(
        suffix_after <= suffix_before + (1 << 20),
        "untouched range grew: {suffix_after} vs {suffix_before}"
    );
}

#[tokio::test]
async fn scanning_whole_keyspace_compacts_away_tombstones() {
    reads_trigger_compaction_of_deleted_prefix(ENTRIES).await;
}

#[tokio::test]
async fn scanning_half_keyspace_compacts_away_tombstones() {
    reads_trigger_compaction_of_deleted_prefix(ENTRIES / 2).await;
}
